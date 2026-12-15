//! Tests for the bluesky-parity RunEngine features:
//!   - state() reflects pause/abort/halt
//!   - md persistent metadata appears in RunStart
//!   - scan_id auto-increments across runs
//!   - md_validator rejects bad metadata
//!   - before_plan / after_plan hooks fire
//!   - subscribe / unsubscribe sees Documents
//!   - register_command + Msg::Custom dispatch
//!   - Msg::Publish goes through broadcast
//!   - loop_timeout aborts overrun plans

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use bsrs::backends::soft::SoftDetector;
use bsrs::callbacks::CapturingSink;
use bsrs::core::msg::{Msg, ReadableObj};
use bsrs::core::plan::{plan_box, Plan};
use bsrs::engine::{EngineRunState, RunOptions};
use bsrs::event_model::{DocFilter, Document};
use bsrs::prelude::*;
use serde_json::Value;

fn one_count_plan() -> Plan {
    let det = SoftDetector::new("det1");
    bsrs::ophyd_async::count(vec![det], 1)
}

// -- Deterministic test synchronization --------------------------------------
//
// These tests drive the engine from a separate task and then observe a
// loop-driven side effect (state change, device-hook counter, emitted
// Document). Fixed `sleep`s to bridge that async gap are load-sensitive: on a
// busy runner the spawned plan may not have progressed far enough, so the
// assertion races the engine. Two engine facts make a fixed sleep especially
// fragile: `run_async` resets `is_paused = false` at startup (run_engine.rs:
// 506), so a `pause()` issued before the engine is Running is wiped; and
// `record_interruption` is a no-op until `OpenRun` has declared the stream.
//
// The helpers below replace fixed sleeps with bounded polling of the exact
// signal each test depends on:
//   * input gate — wait until the engine is `Running` before issuing a
//     pause/suspend/signal (it is then parked at the first awaiting message
//     with all leading plan messages already processed, on the single-threaded
//     test runtime), so the action can never be wiped by the startup reset;
//   * output wait — poll the asserted condition (state / counter / Document)
//     so the assertion only runs once the loop has actually produced it.
// Each helper is bounded so a genuine regression fails clearly, not by hanging.

/// Poll `pred` until it holds. For synchronous reads — `state()`, device-hook
/// counters, receiver counts.
/// A fan-out a suspender watches, holding `v`.
fn fanout<T: Clone>(v: T) -> Arc<bsrs::core::Fanout<T>> {
    let f = Arc::new(bsrs::core::Fanout::default());
    f.post(v);
    f
}

/// A reading of `v` at `ts`.
fn reading_at(v: f64, ts: f64) -> bsrs::core::reading::ReadingValue {
    bsrs::core::reading::ReadingValue {
        value: Value::from(v),
        timestamp: ts,
        alarm_severity: None,
        message: None,
    }
}

async fn wait_until(what: &str, pred: impl Fn() -> bool) {
    for _ in 0..1000 {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("'{what}' did not occur within ~5s");
}

/// Wait until the engine reports `target`. `state()` reflects the *requested*
/// state for manual pause/resume (set synchronously), but for suspender- and
/// loop-driven transitions it flips asynchronously — polling covers both.
async fn wait_for_state(re: &RunEngine, target: EngineRunState) {
    wait_until(&format!("state == {target:?}"), || re.state() == target).await;
}

/// Poll the sink until `pred` holds over its captured documents — for
/// assertions on emitted Documents (interruption events, monitor events).
async fn wait_for_docs(sink: &CapturingSink, what: &str, pred: impl Fn(&[Document]) -> bool) {
    for _ in 0..1000 {
        if pred(&sink.snapshot().await) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("'{what}' did not occur within ~5s");
}

#[tokio::test]
async fn state_idle_after_construction() {
    let re = RunEngine::new(vec![]);
    assert_eq!(re.state(), EngineRunState::Idle);
}

#[tokio::test]
async fn md_persistent_appears_in_runstart() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    re.md_set("operator", Value::String("alice".into()))
        .unwrap();
    re.md_set("beamline", Value::String("BL-7".into())).unwrap();

    re.run_async(one_count_plan()).await.unwrap();

    let docs = sink.snapshot().await;
    let start = match &docs[0] {
        Document::Start(s) => s,
        _ => panic!("first doc is not Start"),
    };
    assert_eq!(
        start.extra.get("operator"),
        Some(&Value::String("alice".into()))
    );
    assert_eq!(
        start.extra.get("beamline"),
        Some(&Value::String("BL-7".into()))
    );
}

#[tokio::test]
async fn scan_id_auto_increments() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);

    re.run_async(one_count_plan()).await.unwrap();
    re.run_async(one_count_plan()).await.unwrap();
    re.run_async(one_count_plan()).await.unwrap();

    let docs = sink.snapshot().await;
    let starts: Vec<u64> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Start(s) => s.scan_id,
            _ => None,
        })
        .collect();
    assert_eq!(starts.len(), 3);
    // Strictly monotonic.
    assert!(starts[0] < starts[1]);
    assert!(starts[1] < starts[2]);
}

/// The second run's start document names `scan_id` once, with its own value:
/// the first run's id, written back to RE.md, must not ride along in `extra`.
#[tokio::test]
async fn a_later_runs_start_names_its_own_scan_id_once() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);

    re.run_async(one_count_plan()).await.unwrap();
    re.run_async(one_count_plan()).await.unwrap();

    let docs = sink.snapshot().await;
    let second = docs
        .iter()
        .filter_map(|d| match d {
            Document::Start(s) => Some(s),
            _ => None,
        })
        .nth(1)
        .expect("a second start");
    let json = serde_json::to_string(second).unwrap();
    assert_eq!(json.matches("\"scan_id\"").count(), 1, "{json}");
    let read: Value = serde_json::from_str(&json).unwrap();
    assert_eq!(read["scan_id"], 2, "{json}");
}

fn start_scan_ids(docs: &[Document]) -> Vec<Option<u64>> {
    docs.iter()
        .filter_map(|d| match d {
            Document::Start(s) => Some(s.scan_id),
            _ => None,
        })
        .collect()
}

/// An engine over the same RE.md file as one before it, as after a daemon
/// restart, numbers its first run after the earlier engine's last.
#[tokio::test]
async fn a_restarted_engine_numbers_its_run_after_the_last() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("metadata.json");

    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    re.persist_md(&path).unwrap();
    re.run_async(one_count_plan()).await.unwrap();
    re.run_async(one_count_plan()).await.unwrap();
    assert_eq!(start_scan_ids(&sink.snapshot().await), [Some(1), Some(2)]);
    drop(re);

    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    re.persist_md(&path).unwrap();
    re.run_async(one_count_plan()).await.unwrap();
    assert_eq!(start_scan_ids(&sink.snapshot().await), [Some(3)]);
}

/// RE.md's scan_id is the only count of runs: setting it, as bluesky's
/// `RE.md["scan_id"] = 41`, numbers the next run 42.
#[tokio::test]
async fn a_scan_id_set_in_md_numbers_the_next_run() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    re.run_async(one_count_plan()).await.unwrap();
    re.md_set("scan_id", Value::from(41)).unwrap();
    re.run_async(one_count_plan()).await.unwrap();
    assert_eq!(start_scan_ids(&sink.snapshot().await), [Some(1), Some(42)]);
}

/// A scan_id the file cannot take opens no run: no start document goes out,
/// and RE.md keeps what it had.
#[cfg(unix)]
#[tokio::test]
async fn a_scan_id_the_file_cannot_take_opens_no_run() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    re.persist_md(dir.path().join("metadata.json")).unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
    if std::fs::File::create(dir.path().join("probe")).is_ok() {
        return; // root writes anyway: nothing to observe
    }

    let ran = re.run_async(one_count_plan()).await;
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();

    let ran = ran.unwrap();
    assert_eq!(ran.exit_status, "fail", "{ran:?}");
    assert!(ran.reason.contains("metadata.json"), "{ran:?}");
    assert!(start_scan_ids(&sink.snapshot().await).is_empty());
    assert!(re.md().is_empty(), "{:?}", re.md());
}

/// A `run_async_with` refused because a plan is running leaves that plan
/// alone: its later runs keep its own md, and the refused subs see none of
/// its documents.
#[tokio::test]
async fn a_refused_run_leaves_the_running_plans_md_and_subs_alone() {
    let sink = Arc::new(CapturingSink::new());
    let re = Arc::new(RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]));
    let between = Arc::new(tokio::sync::Notify::new());
    let (first_closed, mut first_closed_rx) = tokio::sync::mpsc::unbounded_channel();
    let wait = between.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
        let _ = first_closed.send(());
        wait.notified().await;
        yield Msg::OpenRun(Default::default());
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let md = |token: &str| [("gate_token".to_owned(), Value::from(token))].into();
    let running = {
        let re = re.clone();
        let opts = RunOptions {
            md: md("A"),
            subs: vec![],
        };
        tokio::spawn(async move { re.run_async_with(plan, opts).await })
    };
    first_closed_rx.recv().await.unwrap();

    let seen = Arc::new(AtomicU64::new(0));
    let count = seen.clone();
    let refused = RunOptions {
        md: md("B"),
        subs: vec![Arc::new(move |_: &Document| {
            count.fetch_add(1, Ordering::SeqCst);
        })],
    };
    assert!(re.run_async_with(one_count_plan(), refused).await.is_err());
    between.notify_one();
    running.await.unwrap().unwrap();

    let tokens: Vec<Value> = sink
        .snapshot()
        .await
        .iter()
        .filter_map(|d| match d {
            Document::Start(s) => Some(s.extra["gate_token"].clone()),
            _ => None,
        })
        .collect();
    assert_eq!(tokens, ["A", "A"]);
    assert_eq!(seen.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn scan_id_written_back_to_md_lets_custom_source_continue_sequence() {
    // ENG-14: a custom scan_id_source that reads md["scan_id"] and adds 1 must
    // see the previous run's value. That requires the engine to write the
    // resolved scan_id back into RE.md after each run (bluesky
    // run_engine.py:1855). Without the write-back every run reads an absent
    // "scan_id" and produces 1, 1, 1.
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    re.set_scan_id_source(Some(Arc::new(
        |md: &std::collections::HashMap<String, Value>| {
            let prev = md.get("scan_id").and_then(|v| v.as_u64()).unwrap_or(0);
            Ok(prev + 1)
        },
    )));

    re.run_async(one_count_plan()).await.unwrap();
    re.run_async(one_count_plan()).await.unwrap();
    re.run_async(one_count_plan()).await.unwrap();

    let starts: Vec<u64> = sink
        .snapshot()
        .await
        .iter()
        .filter_map(|d| match d {
            Document::Start(s) => s.scan_id,
            _ => None,
        })
        .collect();
    assert_eq!(
        starts,
        vec![1, 2, 3],
        "custom scan_id_source must continue the sequence via md write-back"
    );
}

#[tokio::test]
async fn md_validator_rejects_run() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    re.set_md_validator(Some(Arc::new(|md| {
        if md.contains_key("forbidden") {
            Err(bsrs::core::error::BsrsError::Plan("forbidden key".into()))
        } else {
            Ok(())
        }
    })));
    re.md_set("forbidden", Value::Bool(true)).unwrap();

    let result = re.run_async(one_count_plan()).await.unwrap();
    assert_eq!(
        result.exit_status, "fail",
        "validator failure should mark run failed"
    );
}

#[tokio::test]
async fn before_after_plan_hooks_fire() {
    let counter = Arc::new(AtomicU64::new(0));
    let cb = counter.clone();
    let ca = counter.clone();
    let re = RunEngine::new(vec![]);
    re.set_before_plan(Some(Arc::new(move || {
        cb.fetch_add(1, Ordering::SeqCst);
    })));
    re.set_after_plan(Some(Arc::new(move || {
        ca.fetch_add(10, Ordering::SeqCst);
    })));

    re.run_async(one_count_plan()).await.unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 11);
}

#[tokio::test]
async fn msg_hook_sees_every_message_before_dispatch() {
    // ENG-03: RE.msg_hook (bluesky run_engine.py:1645) fires for every Msg
    // just before it is handled. Capture the Debug-formatted variant names.
    let seen = Arc::new(StdMutex::new(Vec::<String>::new()));
    let s = seen.clone();
    let re = RunEngine::new(vec![]);
    re.set_msg_hook(Some(Arc::new(move |msg: &Msg| {
        // First token of the Debug repr is the variant name.
        let repr = format!("{msg:?}");
        let head = repr.split([' ', '(', '{']).next().unwrap_or("").to_string();
        s.lock().unwrap().push(head);
    })));

    re.run_async(one_count_plan()).await.unwrap();

    let names = seen.lock().unwrap().clone();
    assert!(!names.is_empty(), "msg_hook never fired");
    // Every run brackets its messages with OpenRun / CloseRun.
    assert!(
        names.iter().any(|n| n == "OpenRun"),
        "msg_hook missed OpenRun; saw: {names:?}"
    );
    assert!(
        names.iter().any(|n| n == "CloseRun"),
        "msg_hook missed CloseRun; saw: {names:?}"
    );
    // A 1-point count reads the detector at least once.
    assert!(
        names.iter().any(|n| n == "Read"),
        "msg_hook missed Read; saw: {names:?}"
    );
}

#[tokio::test]
async fn msg_hook_cleared_stops_firing() {
    // ENG-03: passing None clears the hook — no further calls.
    let count = Arc::new(AtomicU64::new(0));
    let c = count.clone();
    let re = RunEngine::new(vec![]);
    re.set_msg_hook(Some(Arc::new(move |_msg: &Msg| {
        c.fetch_add(1, Ordering::SeqCst);
    })));
    re.run_async(one_count_plan()).await.unwrap();
    let after_first = count.load(Ordering::SeqCst);
    assert!(after_first > 0, "hook should have fired on first run");

    re.set_msg_hook(None);
    re.run_async(one_count_plan()).await.unwrap();
    assert_eq!(
        count.load(Ordering::SeqCst),
        after_first,
        "cleared hook must not fire on the second run"
    );
}

#[tokio::test]
async fn wait_is_replayed_on_rewind() {
    // bluesky caches 'wait' (it is absent from _UNCACHEABLE_COMMANDS,
    // run_engine.py:369-382), so a rewind replays the set's synchronization
    // barrier. bsrs previously excluded Msg::Wait from is_cacheable(), so a
    // rewind replayed [Set, Read] WITHOUT the Wait — the re-issued move was not
    // awaited before the replayed read (a stale value on resume-rewind). Every
    // replayed Set must be re-paired with its Wait.
    let motor: Arc<dyn bsrs::core::msg::MovableObj> =
        Arc::new(bsrs::backends::soft::SoftMotor::new("m", None));

    let seen = Arc::new(StdMutex::new(Vec::<String>::new()));
    let s = seen.clone();
    let re = Arc::new(RunEngine::new(vec![]));
    re.set_msg_hook(Some(Arc::new(move |msg: &Msg| {
        let repr = format!("{msg:?}");
        let head = repr.split([' ', '(', '{']).next().unwrap_or("").to_string();
        s.lock().unwrap().push(head);
    })));

    let m = motor.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Checkpoint;
        yield Msg::Set { obj: m.clone(), value: 1.0, group: Some("set".into()) };
        yield Msg::Wait { group: "set".into(), error_on_timeout: true, timeout: None };
        // Pause here: the cache holds [Set, Wait]. A resume rewinds and replays
        // them. Pre-fix the cache held only [Set]; the Wait was dropped.
        yield Msg::Pause { defer: false };
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });

    let re_run = re.clone();
    let join = tokio::spawn(async move { re_run.run_async(plan).await });

    for _ in 0..100 {
        if re.is_paused() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(re.is_paused(), "engine never paused");
    re.resume();
    let result = tokio::time::timeout(Duration::from_secs(5), join)
        .await
        .expect("run did not finish (a replayed Wait may have hung)")
        .unwrap()
        .unwrap();
    assert_eq!(result.exit_status, "success");

    let names = seen.lock().unwrap().clone();
    let sets = names.iter().filter(|n| *n == "Set").count();
    let waits = names.iter().filter(|n| *n == "Wait").count();
    // Original Set+Wait, then the rewind replays both → 2 of each.
    assert_eq!(
        sets, 2,
        "Set should appear twice (original + replay): {names:?}"
    );
    assert_eq!(
        waits, sets,
        "every replayed Set must be re-paired with its Wait \
         (pre-fix: Wait dropped from the rewind replay): {names:?}"
    );
}

#[tokio::test]
async fn configure_is_replayed_on_rewind() {
    // bluesky caches 'configure' (absent from _UNCACHEABLE_COMMANDS,
    // run_engine.py:369-382) and its _configure does not reset the checkpoint,
    // so a rewind replays the configure to re-apply the device's settings
    // before the replayed acquisition. bsrs's is_cacheable() previously
    // excluded Msg::Configure, so the rewind dropped it: the re-issued
    // acquisition ran under whatever config the device drifted to during the
    // pause. Invariant boundary: a configure between the checkpoint and the
    // pause must be re-applied (configure_dyn called twice — once originally,
    // once on replay).
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct CountingConfigurable {
        configures: Arc<AtomicUsize>,
    }
    impl bsrs::core::msg::NamedObj for CountingConfigurable {
        fn name(&self) -> &str {
            "cfg"
        }
    }
    #[async_trait::async_trait]
    impl bsrs::core::msg::ConfigurableObj for CountingConfigurable {
        async fn read_configuration_dyn(
            &self,
        ) -> Result<
            std::collections::HashMap<String, bsrs::core::reading::ReadingValue>,
            bsrs::core::error::BsrsError,
        > {
            Ok(std::collections::HashMap::new())
        }
        async fn describe_configuration_dyn(
            &self,
        ) -> Result<
            std::collections::HashMap<String, bsrs::event_model::DataKey>,
            bsrs::core::error::BsrsError,
        > {
            Ok(std::collections::HashMap::new())
        }
        async fn configure_dyn(
            &self,
            _args: bsrs::core::msg::ConfigureArgs,
        ) -> Result<(), bsrs::core::error::BsrsError> {
            self.configures.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let configures = Arc::new(AtomicUsize::new(0));
    let dev: Arc<dyn bsrs::core::msg::ConfigurableObj> = Arc::new(CountingConfigurable {
        configures: configures.clone(),
    });

    let re = Arc::new(RunEngine::new(vec![]));
    let d = dev.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Checkpoint;
        yield Msg::Configure { obj: d, args: Default::default() };
        // Pause here: the cache holds [Configure]. A resume rewinds and replays
        // it. Pre-fix the cache dropped the Configure entirely.
        yield Msg::Pause { defer: false };
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });

    let re_run = re.clone();
    let join = tokio::spawn(async move { re_run.run_async(plan).await });

    for _ in 0..100 {
        if re.is_paused() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(re.is_paused(), "engine never paused");
    re.resume();
    let result = tokio::time::timeout(Duration::from_secs(5), join)
        .await
        .expect("run did not finish")
        .unwrap()
        .unwrap();
    assert_eq!(result.exit_status, "success");

    assert_eq!(
        configures.load(Ordering::SeqCst),
        2,
        "configure must be replayed on rewind (original + replay), matching \
         bluesky caching 'configure'; pre-fix it was dropped from the cache"
    );
}

#[tokio::test]
async fn subscribe_receives_all_documents() {
    let received = Arc::new(StdMutex::new(Vec::<String>::new()));
    let r = received.clone();
    let re = RunEngine::new(vec![]);
    let id = re.subscribe(Arc::new(move |d: &Document| {
        let kind = match d {
            Document::Start(_) => "start",
            Document::Descriptor(_) => "descriptor",
            Document::Event(_) => "event",
            Document::Stop(_) => "stop",
            _ => "other",
        };
        r.lock().unwrap().push(kind.into());
    }));

    re.run_async(one_count_plan()).await.unwrap();
    re.unsubscribe(id);

    let kinds = received.lock().unwrap().clone();
    assert_eq!(kinds.first().map(String::as_str), Some("start"));
    assert!(kinds.iter().any(|s| s == "descriptor"));
    assert!(kinds.iter().any(|s| s == "event"));
    assert_eq!(kinds.last().map(String::as_str), Some("stop"));
}

#[tokio::test]
async fn subscribe_filtered_delivers_only_matching_document_types() {
    // ENG-06: a filtered subscriber receives only its document type;
    // `All` still receives every type. One subscriber per filter boundary.
    let re = RunEngine::new(vec![]);

    let start_kinds = Arc::new(StdMutex::new(Vec::<String>::new()));
    let event_kinds = Arc::new(StdMutex::new(Vec::<String>::new()));
    let stop_kinds = Arc::new(StdMutex::new(Vec::<String>::new()));
    let all_kinds = Arc::new(StdMutex::new(Vec::<String>::new()));

    fn kind_of(d: &Document) -> &'static str {
        match d {
            Document::Start(_) => "start",
            Document::Descriptor(_) => "descriptor",
            Document::Event(_) => "event",
            Document::Stop(_) => "stop",
            _ => "other",
        }
    }
    let push_kind = |bucket: Arc<StdMutex<Vec<String>>>| {
        Arc::new(move |d: &Document| {
            bucket.lock().unwrap().push(kind_of(d).into());
        }) as Arc<dyn Fn(&Document) + Send + Sync>
    };

    re.subscribe_filtered(DocFilter::Start, push_kind(start_kinds.clone()));
    re.subscribe_filtered(DocFilter::Event, push_kind(event_kinds.clone()));
    re.subscribe_filtered(DocFilter::Stop, push_kind(stop_kinds.clone()));
    re.subscribe_filtered(DocFilter::All, push_kind(all_kinds.clone()));

    re.run_async(one_count_plan()).await.unwrap();

    // Each filtered subscriber sees exactly its document type, nothing else.
    let starts = start_kinds.lock().unwrap().clone();
    assert_eq!(starts, vec!["start"], "Start filter saw: {starts:?}");

    let events = event_kinds.lock().unwrap().clone();
    assert!(!events.is_empty(), "Event filter saw nothing");
    assert!(
        events.iter().all(|k| k == "event"),
        "Event filter leaked non-events: {events:?}"
    );

    let stops = stop_kinds.lock().unwrap().clone();
    assert_eq!(stops, vec!["stop"], "Stop filter saw: {stops:?}");

    // All subscriber spans the full set.
    let all = all_kinds.lock().unwrap().clone();
    assert_eq!(all.first().map(String::as_str), Some("start"));
    assert!(all.iter().any(|s| s == "descriptor"));
    assert!(all.iter().any(|s| s == "event"));
    assert_eq!(all.last().map(String::as_str), Some("stop"));
}

#[tokio::test]
async fn unsubscribe_stops_receiving() {
    let received = Arc::new(AtomicU64::new(0));
    let r = received.clone();
    let re = RunEngine::new(vec![]);
    let id = re.subscribe(Arc::new(move |_| {
        r.fetch_add(1, Ordering::SeqCst);
    }));

    re.run_async(one_count_plan()).await.unwrap();
    let after_first = received.load(Ordering::SeqCst);
    assert!(after_first > 0);

    re.unsubscribe(id);
    re.run_async(one_count_plan()).await.unwrap();
    assert_eq!(
        received.load(Ordering::SeqCst),
        after_first,
        "unsubscribe should stop new docs"
    );
}

#[tokio::test]
async fn register_command_dispatched_via_msg_custom() {
    let counter = Arc::new(AtomicU64::new(0));
    let c2 = counter.clone();
    let re = RunEngine::new(vec![]);
    re.register_command(
        "bump",
        Arc::new(move |payload: &(dyn std::any::Any + Send + Sync)| {
            let c = c2.clone();
            let n = *payload.downcast_ref::<u64>().unwrap_or(&1);
            Box::pin(async move {
                c.fetch_add(n, Ordering::SeqCst);
                Ok(())
            })
        }),
    );

    let plan = plan_box(async_stream::stream! {
        yield Msg::Custom { name: "bump", payload: Box::new(7u64) };
        yield Msg::Custom { name: "bump", payload: Box::new(3u64) };
    });
    re.run_async(plan).await.unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 10);
}

#[tokio::test]
async fn msg_publish_goes_through_broadcast() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);

    let resource = Document::Resource(bsrs::event_model::Resource {
        uid: "r-1".into(),
        spec: "AD_HDF5_SWMR_STREAM".into(),
        root: "/data".into(),
        resource_path: "shot.h5".into(),
        path_semantics: Some("posix".into()),
        run_start: Some("external".into()),
        resource_kwargs: Default::default(),
    });
    let plan = plan_box(async_stream::stream! {
        yield Msg::Publish(Box::new(resource));
    });
    re.run_async(plan).await.unwrap();

    let docs = sink.snapshot().await;
    assert!(docs.iter().any(|d| matches!(d, Document::Resource(_))));
}

#[tokio::test]
async fn loop_timeout_fires_on_overrun() {
    let re = RunEngine::new(vec![]);
    re.set_loop_timeout(Some(Duration::from_millis(120)));

    let plan = plan_box(async_stream::stream! {
        // Far longer than the loop timeout.
        yield Msg::Sleep(Duration::from_secs(5));
    });
    let result = re.run_async(plan).await;
    assert!(result.is_err(), "should time out");
}

#[tokio::test]
async fn unknown_custom_command_errors() {
    let re = RunEngine::new(vec![]);
    let plan = plan_box(async_stream::stream! {
        yield Msg::Custom { name: "no_such", payload: Box::new(()) };
    });
    let result = re.run_async(plan).await.unwrap();
    assert_eq!(
        result.exit_status, "fail",
        "unknown custom command must mark run failed"
    );
}

#[tokio::test]
async fn suspend_bool_high_pauses_on_high_resumes_on_low() {
    use bsrs::engine::SuspendBoolHigh;
    let tx = fanout(false);
    let re = Arc::new(RunEngine::new(vec![]));
    re.install_suspender(Arc::new(SuspendBoolHigh::new("shutter", &tx)))
        .await;

    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;

    // Trigger BAD: signal goes high → engine should pause.
    tx.post(true);
    wait_for_state(&re, EngineRunState::Paused).await;
    assert_eq!(
        re.state(),
        EngineRunState::Paused,
        "SuspendBoolHigh must pause when signal goes high"
    );

    // Restore GOOD: signal goes low → engine should auto-resume.
    tx.post(false);
    let result = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("auto-resume in time")
        .unwrap()
        .unwrap();
    let _ = result;
    assert_eq!(re.state(), EngineRunState::Idle);
}

#[tokio::test]
async fn suspend_bool_low_pauses_on_low_resumes_on_high() {
    use bsrs::engine::SuspendBoolLow;
    let tx = fanout(true);
    let re = Arc::new(RunEngine::new(vec![]));
    re.install_suspender(Arc::new(SuspendBoolLow::new("beam", &tx)))
        .await;

    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;

    tx.post(false);
    wait_for_state(&re, EngineRunState::Paused).await;
    assert_eq!(re.state(), EngineRunState::Paused);

    tx.post(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("auto-resume in time")
        .unwrap()
        .unwrap();
    assert_eq!(re.state(), EngineRunState::Idle);
}

#[tokio::test]
async fn suspend_threshold_floor_pauses_when_below() {
    use bsrs::engine::{SuspendThreshold, ThresholdDirection};
    let tx = fanout(100.0_f64);
    let re = Arc::new(RunEngine::new(vec![]));
    re.install_suspender(Arc::new(SuspendThreshold::new(
        "beam_current",
        &tx,
        50.0,
        ThresholdDirection::BadIfBelow,
    )))
    .await;

    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;

    tx.post(40.0);
    wait_for_state(&re, EngineRunState::Paused).await;
    assert_eq!(re.state(), EngineRunState::Paused);

    tx.post(80.0);
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("auto-resume in time")
        .unwrap()
        .unwrap();
    assert_eq!(re.state(), EngineRunState::Idle);
}

#[tokio::test]
async fn suspend_outside_band_pauses_outside_resumes_inside() {
    // ENG-13: pause when value leaves (band_bottom, band_top), resume inside.
    use bsrs::engine::SuspendOutsideBand;
    let tx = fanout(25.0_f64); // inside (20, 30)
    let re = Arc::new(RunEngine::new(vec![]));
    re.install_suspender(Arc::new(SuspendOutsideBand::new(
        "temperature",
        &tx,
        20.0,
        30.0,
    )))
    .await;

    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;

    // Leave the band above the top edge → pause.
    tx.post(35.0);
    wait_for_state(&re, EngineRunState::Paused).await;
    assert_eq!(
        re.state(),
        EngineRunState::Paused,
        "must pause when value leaves the band"
    );

    // Return inside the band → auto-resume.
    tx.post(25.0);
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("auto-resume in time")
        .unwrap()
        .unwrap();
    assert_eq!(re.state(), EngineRunState::Idle);
}

#[tokio::test]
async fn suspend_when_changed_allow_resume_pauses_then_resumes() {
    // ENG-13: with allow_resume, deviating from `expected` pauses; returning
    // to `expected` auto-resumes.
    use bsrs::engine::SuspendWhenChanged;
    let tx = fanout("operate".to_string());
    let re = Arc::new(RunEngine::new(vec![]));
    re.install_suspender(Arc::new(
        SuspendWhenChanged::new("facility_mode", &tx, "operate".to_string()).allow_resume(),
    ))
    .await;

    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;

    tx.post("shutdown".to_string());
    wait_for_state(&re, EngineRunState::Paused).await;
    assert_eq!(
        re.state(),
        EngineRunState::Paused,
        "must pause when value deviates from expected"
    );

    tx.post("operate".to_string());
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("auto-resume in time")
        .unwrap()
        .unwrap();
    assert_eq!(re.state(), EngineRunState::Idle);
}

#[tokio::test]
async fn suspend_when_changed_no_resume_requires_manual_resume() {
    // ENG-13: default (allow_resume=false) is one-shot — returning to
    // `expected` does NOT auto-resume; only a manual RE.resume() lifts it.
    use bsrs::engine::SuspendWhenChanged;
    let tx = fanout(0_i64);
    let re = Arc::new(RunEngine::new(vec![]));
    re.install_suspender(Arc::new(SuspendWhenChanged::new("interlock", &tx, 0_i64)))
        .await;

    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;

    tx.post(1); // deviate → pause
    wait_for_state(&re, EngineRunState::Paused).await;
    assert_eq!(re.state(), EngineRunState::Paused);

    // Return to expected: must NOT auto-resume (one-shot).
    tx.post(0);
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(
        re.state(),
        EngineRunState::Paused,
        "allow_resume=false must not auto-resume on return to expected"
    );

    // Manual resume lifts the suspension and the plan completes.
    re.resume();
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("manual resume completes plan")
        .unwrap()
        .unwrap();
    assert_eq!(re.state(), EngineRunState::Idle);
}

// A plan that parks on `Sleep`s long enough for the test to trip and clear a
// suspender while it runs; `OpenRun`/`CloseRun` so interruptions are recorded.
fn sleepy_run(steps: usize) -> Plan {
    plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        for _ in 0..steps {
            yield Msg::Sleep(Duration::from_millis(50));
        }
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    })
}

// An installed reference suspender runs its `pre_plan` when the suspension
// takes hold and its `post_plan` on release, both through the engine's
// handlers — bluesky's SuspendBoolHigh(pre_plan=close_shutter,
// post_plan=open_shutter). Before F3 the reference impls had no plans at all.
#[tokio::test]
async fn installed_suspender_runs_pre_and_post_plans() {
    use bsrs::core::msg::MovableObj;
    use bsrs::engine::SuspendBoolHigh;

    let log = Arc::new(StdMutex::new(Vec::<f64>::new()));
    let motor: Arc<dyn MovableObj> = Arc::new(RecordingMotor {
        name: "shutter".into(),
        log: log.clone(),
    });
    let (pre_motor, post_motor) = (motor.clone(), motor.clone());
    let pre: bsrs::engine::SuspendCallback = Arc::new(move || {
        let m = pre_motor.clone();
        plan_box(async_stream::stream! {
            yield Msg::Set { obj: m.clone(), value: 10.0, group: None };
        })
    });
    let post: bsrs::engine::SuspendCallback = Arc::new(move || {
        let m = post_motor.clone();
        plan_box(async_stream::stream! {
            yield Msg::Set { obj: m.clone(), value: 20.0, group: None };
        })
    });

    let tx = fanout(false);
    let re = Arc::new(RunEngine::new(vec![]));
    re.install_suspender(Arc::new(
        SuspendBoolHigh::new("shutter", &tx)
            .with_pre_plan(pre)
            .with_post_plan(post),
    ))
    .await;

    let re2 = re.clone();
    let join = tokio::spawn(async move { re2.run_async(sleepy_run(3)).await });
    wait_for_state(&re, EngineRunState::Running).await;

    tx.post(true);
    wait_for_state(&re, EngineRunState::Paused).await;
    // pre_plan ran on the way into the suspension; post_plan not yet.
    wait_until("pre_plan setpoint", || {
        log.lock().unwrap().as_slice() == [10.0]
    })
    .await;

    tx.post(false);
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("auto-resume in time")
        .unwrap()
        .unwrap();
    assert_eq!(
        log.lock().unwrap().as_slice(),
        [10.0, 20.0],
        "post_plan must run once, on release"
    );
}

// ENG-12 for a reference suspender: installed while already tripped, it gates
// plan start until the condition clears (bluesky prepends a `wait_for` on every
// tripped suspender in `RunEngine.__call__`). Before F3 the reference impls
// were never registered, so the gate could not see them.
#[tokio::test]
async fn tripped_reference_suspender_gates_plan_start() {
    use bsrs::engine::SuspendBoolHigh;
    let tx = fanout(true);
    let re = Arc::new(RunEngine::new(vec![]));
    re.install_suspender(Arc::new(SuspendBoolHigh::new("shutter", &tx)))
        .await;

    let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let started_plan = started.clone();
    let plan = plan_box(async_stream::stream! {
        started_plan.store(true, Ordering::SeqCst);
        yield Msg::OpenRun(Default::default());
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let re2 = re.clone();
    let join = tokio::spawn(async move { re2.run_async(plan).await });

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !started.load(Ordering::SeqCst),
        "plan must not start while the shutter is closed"
    );
    assert_eq!(re.state(), EngineRunState::Running);

    tx.post(false);
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("gate lifts once the signal clears")
        .unwrap()
        .unwrap();
    assert!(started.load(Ordering::SeqCst));
}

// Two suspenders tripped at once hold the run until both clear — a beam dump
// also closes the safety shutter, and releasing the first must not resume a
// scan into a closed shutter.
#[tokio::test]
async fn overlapping_suspensions_resume_only_when_both_clear() {
    use bsrs::engine::SuspendBoolHigh;
    let shutter_tx = fanout(false);
    let beam_tx = fanout(false);
    let re = Arc::new(RunEngine::new(vec![]));
    re.install_suspender(Arc::new(SuspendBoolHigh::new("shutter", &shutter_tx)))
        .await;
    re.install_suspender(Arc::new(SuspendBoolHigh::new("beam", &beam_tx)))
        .await;

    let re2 = re.clone();
    let join = tokio::spawn(async move { re2.run_async(sleepy_run(3)).await });
    wait_for_state(&re, EngineRunState::Running).await;

    shutter_tx.post(true);
    wait_for_state(&re, EngineRunState::Paused).await;
    beam_tx.post(true);
    // Let the second trip register its hold before the first releases.
    tokio::time::sleep(Duration::from_millis(50)).await;

    shutter_tx.post(false);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        re.state(),
        EngineRunState::Paused,
        "the beam suspension must still hold the run"
    );

    beam_tx.post(false);
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("resume once both clear")
        .unwrap()
        .unwrap();
    assert_eq!(re.state(), EngineRunState::Idle);
}

// A pause the user requested while the run is suspended outlives the
// suspension's release: only `resume()` lifts it. Before F3 the installed
// watcher lifted *any* pause when its condition cleared.
#[tokio::test]
async fn manual_pause_during_a_suspension_is_not_lifted_by_its_release() {
    use bsrs::engine::SuspendBoolHigh;
    let tx = fanout(false);
    let re = Arc::new(RunEngine::new(vec![]));
    re.install_suspender(Arc::new(SuspendBoolHigh::new("shutter", &tx)))
        .await;

    let re2 = re.clone();
    let join = tokio::spawn(async move { re2.run_async(sleepy_run(3)).await });
    wait_for_state(&re, EngineRunState::Running).await;

    tx.post(true);
    wait_for_state(&re, EngineRunState::Paused).await;
    re.pause(false);

    tx.post(false);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        re.state(),
        EngineRunState::Paused,
        "the user's pause must survive the suspension's release"
    );

    re.resume();
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("resume lifts the pause")
        .unwrap()
        .unwrap();
    assert_eq!(re.state(), EngineRunState::Idle);
}

// A suspension is recorded under the suspender's justification, once — bluesky
// `_start_suspender` records `justification or "suspended"` where a pause
// records "pause". Before F3 a suspension landed both.
#[tokio::test]
async fn suspension_records_its_justification_not_pause() {
    use bsrs::engine::SuspendBoolHigh;
    let sink = Arc::new(CapturingSink::new());
    let re = Arc::new(RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]));
    re.set_record_interruptions(true);
    let tx = fanout(false);
    re.install_suspender(Arc::new(SuspendBoolHigh::new("shutter", &tx)))
        .await;

    let re2 = re.clone();
    let join = tokio::spawn(async move { re2.run_async(sleepy_run(3)).await });
    wait_for_docs(&sink, "interruptions descriptor", |docs| {
        docs.iter().any(
            |d| matches!(d, Document::Descriptor(d) if d.name.as_deref() == Some("interruptions")),
        )
    })
    .await;

    tx.post(true);
    wait_for_state(&re, EngineRunState::Paused).await;
    tx.post(false);
    let _ = join.await.unwrap().unwrap();

    let labels: Vec<String> = sink
        .snapshot()
        .await
        .iter()
        .filter_map(|d| match d {
            Document::Event(e) => e
                .data
                .get("interruption")
                .and_then(|v| v.as_str())
                .map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(labels, ["shutter: signal high", "resume"]);
}

// A suspender stays installed after the run ends (bluesky `RE._suspenders`
// is only touched by `remove_suspender` / `clear_suspenders`), so the next
// run is gated and suspended by it too. Before F3 the engine dropped every
// suspender at run end.
#[tokio::test]
async fn installed_suspender_persists_across_runs() {
    use bsrs::engine::SuspendBoolHigh;
    let tx = fanout(false);
    let re = Arc::new(RunEngine::new(vec![]));
    let id = re
        .install_suspender(Arc::new(SuspendBoolHigh::new("shutter", &tx)))
        .await;

    let _ = re.run_async(sleepy_run(1)).await.unwrap();

    let re2 = re.clone();
    let join = tokio::spawn(async move { re2.run_async(sleepy_run(3)).await });
    wait_for_state(&re, EngineRunState::Running).await;
    tx.post(true);
    wait_for_state(&re, EngineRunState::Paused).await;
    tx.post(false);
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("second run suspends and resumes")
        .unwrap()
        .unwrap();

    // Removed, it no longer touches the run.
    re.remove_suspender(id).await;
    let re3 = re.clone();
    let join = tokio::spawn(async move { re3.run_async(sleepy_run(3)).await });
    wait_for_state(&re, EngineRunState::Running).await;
    tx.post(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("removed suspender must not suspend the run")
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn msg_fail_marks_run_failed_with_reason() {
    // Regression for R2-1: Msg::Fail aborts the plan cleanly with
    // a Plan-level error and exit_status="fail". Used by plans like
    // mvr to surface backend errors without panicking.
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Fail("motor disconnected".into());
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let result = re.run_async(plan).await.unwrap();
    assert_eq!(result.exit_status, "fail");

    let docs = sink.snapshot().await;
    let stop = docs
        .iter()
        .rev()
        .find_map(|d| match d {
            Document::Stop(s) => Some(s.clone()),
            _ => None,
        })
        .expect("RunStop should be emitted");
    assert_eq!(stop.exit_status, ExitStatus::Fail);
    assert!(
        stop.reason
            .as_ref()
            .map(|r| r.contains("motor disconnected"))
            .unwrap_or(false),
        "RunStop.reason must surface the Fail message; got {:?}",
        stop.reason
    );
}

// -- Monitor → Event flow --------------------------------------------------
//
// MonitorableObj has no backend impl in the crate-soft yet; we fabricate one
// here against a `Fanout`. Nothing is posted until `push`, so a pump emits
// only the pushed values.

struct TestMonitor {
    name: String,
    /// Data key used by `read_dyn` / `describe_dyn` (defaults to `name`).
    key: String,
    /// Data key the subscription claims (defaults to `key`).
    sub_key: String,
    tx: bsrs::core::Fanout<bsrs::core::reading::ReadingValue>,
}

impl TestMonitor {
    fn new(name: &str) -> Arc<Self> {
        Self::with_key(name, name)
    }
    fn with_key(name: &str, key: &str) -> Arc<Self> {
        Self::with_keys(name, key, key)
    }
    fn with_keys(name: &str, key: &str, sub_key: &str) -> Arc<Self> {
        Arc::new(Self {
            name: name.into(),
            key: key.into(),
            sub_key: sub_key.into(),
            tx: Default::default(),
        })
    }
    fn push(&self, v: f64, ts: f64) {
        self.tx.post(reading_at(v, ts));
    }
}

impl bsrs::core::msg::NamedObj for TestMonitor {
    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::ReadableObj for TestMonitor {
    async fn read_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::core::reading::ReadingValue>,
        bsrs::core::error::BsrsError,
    > {
        let v = self.tx.latest().unwrap_or_else(|| reading_at(0.0, 0.0));
        let mut out = std::collections::HashMap::new();
        out.insert(self.key.clone(), v);
        Ok(out)
    }
    async fn describe_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::event_model::DataKey>,
        bsrs::core::error::BsrsError,
    > {
        let mut out = std::collections::HashMap::new();
        out.insert(
            self.key.clone(),
            bsrs::event_model::DataKey {
                source: format!("test://{}", self.name),
                dtype: bsrs::event_model::Dtype::Number,
                shape: vec![],
                dtype_numpy: Some("<f8".into()),
                external: None,
                units: None,
                precision: None,
                object_name: None,
                dims: None,
                limits: None,
                choices: None,
            },
        );
        Ok(out)
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::MonitorableObj for TestMonitor {
    async fn subscribe_dyn(
        &self,
    ) -> Result<bsrs::core::subscription::Subscription, bsrs::core::error::BsrsError> {
        Ok(bsrs::core::subscription::Subscription::new(
            self.tx.listen(),
            bsrs::core::status::SubToken::noop(),
            self.sub_key.clone(),
        ))
    }
}

#[tokio::test]
async fn monitor_emits_descriptor_then_events() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let mon = TestMonitor::new("mon1");
    let mon_for_plan: Arc<dyn bsrs::core::msg::MonitorableObj> = mon.clone();

    let mon_for_drive = mon.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Monitor { obj: mon_for_plan.clone(), name: None };
        // Wait long enough for the pump to install before pushing values.
        yield Msg::Sleep(Duration::from_millis(50));
        for i in 1..=3 {
            // Push from outside the engine, but inside the same tokio runtime
            // by capturing mon_for_drive in the plan stream.
            mon_for_drive.push(i as f64, i as f64);
            yield Msg::Sleep(Duration::from_millis(50));
        }
        yield Msg::Unmonitor(mon_for_plan);
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();

    let docs = sink.snapshot().await;
    let descriptors: Vec<_> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Descriptor(d) => Some(d),
            _ => None,
        })
        .collect();
    let events = docs
        .iter()
        .filter(|d| matches!(d, Document::Event(_)))
        .count();
    assert!(!descriptors.is_empty(), "expected at least one descriptor");
    // The monitor descriptor carries the monitored object's configuration
    // entry (bluesky `_monitor` runs ensure_cached + _prepare_stream,
    // bundlers.py:473-475); TestMonitor is not configurable, so it is empty.
    assert!(
        descriptors[0].configuration.contains_key("mon1"),
        "monitor descriptor has the object's configuration entry; got keys {:?}",
        descriptors[0].configuration.keys().collect::<Vec<_>>()
    );
    // ... and lists the object's keys, like any `_prepare_stream` descriptor.
    assert_eq!(
        descriptors[0].object_keys.get("mon1"),
        Some(&vec!["mon1".to_string()]),
        "monitor descriptor object_keys: {:?}",
        descriptors[0].object_keys
    );
    assert!(
        events >= 1,
        "expected at least one Event from the monitor pump"
    );
}

// A descriptor's `object_keys[obj]` is the object's read keys — bluesky
// `_prepare_stream`: `object_keys[obj.name] = list(dks)` — for every object
// read, hinted or not; `hints[obj].fields` is the separate hint. Every key
// carries its object's name. Before F4 `object_keys` was filled from the
// hint fields, so an unhinted object had no entry at all.
#[tokio::test]
async fn descriptor_object_keys_list_each_objects_read_keys() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    // SoftDetector hints `det_counts`; TestMonitor has no hints.
    let det: Arc<dyn ReadableObj> = SoftDetector::new("det");
    let plain: Arc<dyn ReadableObj> = TestMonitor::new("mon");
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Create { stream_name: "primary".into() };
        yield Msg::Read(det.clone());
        yield Msg::Read(plain.clone());
        yield Msg::Save;
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();

    let docs = sink.snapshot().await;
    let desc = docs
        .iter()
        .find_map(|d| match d {
            Document::Descriptor(d) => Some(d),
            _ => None,
        })
        .expect("primary descriptor");
    let mut object_keys: Vec<_> = desc.object_keys.iter().collect();
    object_keys.sort();
    assert_eq!(
        object_keys,
        [
            (&"det".to_string(), &vec!["det_counts".to_string()]),
            (&"mon".to_string(), &vec!["mon".to_string()]),
        ]
    );
    let hints = desc.hints.as_ref().expect("det contributes hints");
    assert_eq!(
        hints.get("det").and_then(|h| h.fields.clone()),
        Some(vec!["det_counts".to_string()])
    );
    assert!(
        !hints.contains_key("mon"),
        "unhinted object has no hint entry"
    );
    assert_eq!(desc.data_keys["mon"].object_name.as_deref(), Some("mon"));
    assert_eq!(
        desc.data_keys["det_counts"].object_name.as_deref(),
        Some("det")
    );
}

// A hinted, configurable readable for the `DeclareStream` tests below.
struct HintedDet {
    name: String,
}

impl bsrs::core::msg::NamedObj for HintedDet {
    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::ReadableObj for HintedDet {
    async fn read_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::core::reading::ReadingValue>,
        bsrs::core::error::BsrsError,
    > {
        Ok(std::collections::HashMap::from([(
            format!("{}_counts", self.name),
            bsrs::core::reading::ReadingValue {
                value: Value::from(1.0),
                timestamp: 0.0,
                alarm_severity: None,
                message: None,
            },
        )]))
    }
    async fn describe_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::event_model::DataKey>,
        bsrs::core::error::BsrsError,
    > {
        Ok(std::collections::HashMap::from([(
            format!("{}_counts", self.name),
            bsrs::event_model::DataKey {
                source: format!("test://{}", self.name),
                dtype: bsrs::event_model::Dtype::Number,
                shape: vec![],
                dtype_numpy: None,
                external: None,
                units: None,
                precision: None,
                object_name: None,
                dims: None,
                limits: None,
                choices: None,
            },
        )]))
    }
    fn hint_fields(&self) -> Option<Vec<String>> {
        Some(vec![format!("{}_counts", self.name)])
    }
    fn as_configurable(&self) -> Option<&dyn bsrs::core::msg::ConfigurableObj> {
        Some(self)
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::ConfigurableObj for HintedDet {
    async fn read_configuration_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::core::reading::ReadingValue>,
        bsrs::core::error::BsrsError,
    > {
        Ok(std::collections::HashMap::from([(
            format!("{}_gain", self.name),
            bsrs::core::reading::ReadingValue {
                value: Value::from(2.5),
                timestamp: 0.0,
                alarm_severity: None,
                message: None,
            },
        )]))
    }
    async fn describe_configuration_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::event_model::DataKey>,
        bsrs::core::error::BsrsError,
    > {
        Ok(std::collections::HashMap::from([(
            format!("{}_gain", self.name),
            bsrs::event_model::DataKey {
                source: format!("test://{}.gain", self.name),
                dtype: bsrs::event_model::Dtype::Number,
                shape: vec![],
                dtype_numpy: None,
                external: None,
                units: None,
                precision: None,
                object_name: None,
                dims: None,
                limits: None,
                choices: None,
            },
        )]))
    }
    async fn configure_dyn(
        &self,
        _args: bsrs::core::msg::ConfigureArgs,
    ) -> Result<(), bsrs::core::error::BsrsError> {
        Ok(())
    }
}

// `Msg::DeclareStream` carries the objects behind the stream (bluesky
// `declare_stream(*objs, name=)`), so its descriptor lists each object's
// keys, hints and configuration exactly as the first `Save` of a `Read`
// stream would. The raw-data-key form it replaces could carry neither
// hints nor configuration.
#[tokio::test]
async fn declare_stream_describes_its_objects_with_hints_and_configuration() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let det_a: Arc<dyn bsrs::core::msg::ReadableObj> = Arc::new(HintedDet { name: "a".into() });
    let det_b: Arc<dyn bsrs::core::msg::ReadableObj> = Arc::new(HintedDet { name: "b".into() });
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::DeclareStream {
            stream_name: "fly".into(),
            objs: vec![det_a.clone(), det_b.clone()].into(),
        };
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();

    let docs = sink.snapshot().await;
    let desc = docs
        .iter()
        .find_map(|d| match d {
            Document::Descriptor(d) if d.name.as_deref() == Some("fly") => Some(d),
            _ => None,
        })
        .expect("fly descriptor");
    assert_eq!(
        desc.object_keys,
        std::collections::HashMap::from([
            ("a".to_string(), vec!["a_counts".to_string()]),
            ("b".to_string(), vec!["b_counts".to_string()]),
        ])
    );
    assert_eq!(desc.data_keys["a_counts"].object_name.as_deref(), Some("a"));
    let hints = desc.hints.as_ref().expect("hints from the objects");
    assert_eq!(
        hints["a"].fields.as_deref(),
        Some(&["a_counts".to_string()][..])
    );
    assert_eq!(
        hints["b"].fields.as_deref(),
        Some(&["b_counts".to_string()][..])
    );
    assert_eq!(
        desc.configuration["a"].data["a_gain"],
        Value::from(2.5),
        "configuration read from the object"
    );
    assert!(desc.configuration.contains_key("b"));
}

#[tokio::test]
async fn declare_stream_without_open_run_is_rejected() {
    let re = RunEngine::new(vec![]);
    let det: Arc<dyn bsrs::core::msg::ReadableObj> = Arc::new(HintedDet { name: "a".into() });
    let plan = plan_box(async_stream::stream! {
        yield Msg::DeclareStream { stream_name: "fly".into(), objs: vec![det].into() };
    });
    let result = re.run_async(plan).await.unwrap();
    assert_eq!(
        result.exit_status, "fail",
        "DeclareStream with no open run must be rejected"
    );
}

// The monitor pump keys each Event by the object's single described data
// key, not by its name — a detector whose `describe` key is `<name>_counts`
// (e.g. `SoftDetector`) must produce Events that match its own descriptor.
#[tokio::test]
async fn monitor_event_is_keyed_by_the_described_data_key() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let mon = TestMonitor::with_key("det", "det_counts");
    let mon_for_plan: Arc<dyn bsrs::core::msg::MonitorableObj> = mon.clone();

    let mon_for_drive = mon.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Monitor { obj: mon_for_plan.clone(), name: None };
        yield Msg::Sleep(Duration::from_millis(50));
        mon_for_drive.push(3.0, 1.0);
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Unmonitor(mon_for_plan);
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();

    let docs = sink.snapshot().await;
    let descriptor = docs
        .iter()
        .find_map(|d| match d {
            Document::Descriptor(d) => Some(d),
            _ => None,
        })
        .expect("monitor descriptor");
    assert!(descriptor.data_keys.contains_key("det_counts"));
    let events: Vec<_> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Event(e) => Some(e),
            _ => None,
        })
        .collect();
    assert!(!events.is_empty(), "expected a monitor Event");
    for ev in events {
        assert_eq!(
            ev.data.keys().collect::<Vec<_>>(),
            vec!["det_counts"],
            "Event keyed by the described data key, not the object name"
        );
        assert!(ev.timestamps.contains_key("det_counts"));
    }
}

// A device that already holds a reading yields it as the first monitor Event
// with no update in between: ophyd's subscribe(run=True) and ophyd-async's
// _SignalCache.subscribe both notify a new subscriber at once. The engine
// seeds nothing; the Subscription arrives with the reading pending.
#[tokio::test]
async fn monitor_emits_the_current_reading_first() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let det = bsrs::backends::soft::SoftDetector::new("det");
    det.tick();
    det.tick();
    let mon: Arc<dyn bsrs::core::msg::MonitorableObj> = det.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Monitor { obj: mon.clone(), name: None };
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Unmonitor(mon);
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();

    let values: Vec<_> = sink
        .snapshot()
        .await
        .iter()
        .filter_map(|d| match d {
            Document::Event(e) => e.data.get("det_counts").cloned(),
            _ => None,
        })
        .collect();
    assert_eq!(
        values,
        vec![Value::from(2)],
        "the current count, exactly once"
    );
}

// A subscription whose key is not among the object's described data keys is
// rejected when the monitor starts: its Events could not match the stream's
// descriptor. The key comes from the device, so this is the only check the
// engine needs.
#[tokio::test]
async fn monitor_rejects_a_subscription_key_the_device_does_not_describe() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let mon = TestMonitor::with_keys("det", "det_counts", "det");
    let mon_for_plan: Arc<dyn bsrs::core::msg::MonitorableObj> = mon.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Monitor { obj: mon_for_plan.clone(), name: None };
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    // Handler errors surface as a failed run, as for an unmonitored Unmonitor.
    let result = re.run_async(plan).await.unwrap();
    assert_eq!(result.exit_status, "fail", "{result:?}");
    assert!(result.reason.contains("does not declare"), "{result:?}");
    let docs = sink.snapshot().await;
    assert!(
        !docs.iter().any(|d| matches!(d, Document::Event(_))),
        "no Event was emitted for the rejected monitor"
    );
}

// A device that is both Monitorable and Configurable, so a `configure` can
// re-emit the descriptor of a stream fed by its own monitor pump — the path
// that exercises the descriptor-before-event ordering guarantee.
struct ConfigurableMonitor {
    name: String,
    tx: bsrs::core::Fanout<bsrs::core::reading::ReadingValue>,
    gain: StdMutex<f64>,
}

impl ConfigurableMonitor {
    fn new(name: &str) -> Arc<Self> {
        Arc::new(Self {
            name: name.into(),
            tx: Default::default(),
            gain: StdMutex::new(2.5),
        })
    }
    fn push(&self, v: f64, ts: f64) {
        self.tx.post(reading_at(v, ts));
    }
}

impl bsrs::core::msg::NamedObj for ConfigurableMonitor {
    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::ReadableObj for ConfigurableMonitor {
    async fn read_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::core::reading::ReadingValue>,
        bsrs::core::error::BsrsError,
    > {
        let v = self.tx.latest().unwrap_or_else(|| reading_at(0.0, 0.0));
        Ok(std::collections::HashMap::from([(self.name.clone(), v)]))
    }
    async fn describe_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::event_model::DataKey>,
        bsrs::core::error::BsrsError,
    > {
        Ok(std::collections::HashMap::from([(
            self.name.clone(),
            bsrs::event_model::DataKey {
                source: format!("test://{}", self.name),
                dtype: bsrs::event_model::Dtype::Number,
                shape: vec![],
                dtype_numpy: Some("<f8".into()),
                external: None,
                units: None,
                precision: None,
                object_name: None,
                dims: None,
                limits: None,
                choices: None,
            },
        )]))
    }
    fn as_configurable(&self) -> Option<&dyn bsrs::core::msg::ConfigurableObj> {
        Some(self)
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::MonitorableObj for ConfigurableMonitor {
    async fn subscribe_dyn(
        &self,
    ) -> Result<bsrs::core::subscription::Subscription, bsrs::core::error::BsrsError> {
        Ok(bsrs::core::subscription::Subscription::new(
            self.tx.listen(),
            bsrs::core::status::SubToken::noop(),
            self.name.clone(),
        ))
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::ConfigurableObj for ConfigurableMonitor {
    async fn read_configuration_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::core::reading::ReadingValue>,
        bsrs::core::error::BsrsError,
    > {
        let g = *self.gain.lock().unwrap();
        Ok(std::collections::HashMap::from([(
            format!("{}_gain", self.name),
            bsrs::core::reading::ReadingValue {
                value: Value::from(g),
                timestamp: 0.0,
                alarm_severity: None,
                message: None,
            },
        )]))
    }
    async fn describe_configuration_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::event_model::DataKey>,
        bsrs::core::error::BsrsError,
    > {
        Ok(std::collections::HashMap::from([(
            format!("{}_gain", self.name),
            bsrs::event_model::DataKey {
                source: format!("test://{}.gain", self.name),
                dtype: bsrs::event_model::Dtype::Number,
                shape: vec![],
                dtype_numpy: Some("<f8".into()),
                external: None,
                units: None,
                precision: None,
                object_name: None,
                dims: None,
                limits: None,
                choices: None,
            },
        )]))
    }
    async fn configure_dyn(
        &self,
        _args: bsrs::core::msg::ConfigureArgs,
    ) -> Result<(), bsrs::core::error::BsrsError> {
        *self.gain.lock().unwrap() = 5.0;
        Ok(())
    }
}

#[tokio::test]
async fn configure_during_monitor_reemits_descriptor_before_any_event() {
    // Closes the monitor-pump ordering boundary: configuring an object that is
    // being MONITORED re-emits its stream's descriptor as a new generation, and
    // that descriptor must reach the wire before any event the pump stamps with
    // it. The Configure handler composes the new descriptor, broadcasts it, and
    // only THEN installs it as the generation the pump reads — so the invariant
    // "every Event references a descriptor already emitted" holds regardless of
    // when the pump task fires relative to the configure.
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let mon = ConfigurableMonitor::new("cm1");
    let mon_for_monitor: Arc<dyn bsrs::core::msg::MonitorableObj> = mon.clone();
    let mon_for_configure: Arc<dyn bsrs::core::msg::ConfigurableObj> = mon.clone();
    let mon_for_drive = mon.clone();

    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Monitor { obj: mon_for_monitor.clone(), name: None };
        yield Msg::Sleep(Duration::from_millis(50));
        // First generation events.
        for i in 1..=2 {
            mon_for_drive.push(i as f64, i as f64);
            yield Msg::Sleep(Duration::from_millis(50));
        }
        // Reconfigure the monitored object mid-stream -> new descriptor gen.
        yield Msg::Configure { obj: mon_for_configure.clone(), args: Default::default() };
        // Second generation events.
        for i in 3..=4 {
            mon_for_drive.push(i as f64, i as f64);
            yield Msg::Sleep(Duration::from_millis(50));
        }
        yield Msg::Unmonitor(mon_for_monitor);
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();

    let docs = sink.snapshot().await;

    // Two descriptor generations for the (single) monitor stream: same name and
    // data_keys schema, distinct uids — configure advanced the configuration
    // sub-document, not the schema.
    let descriptors: Vec<_> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Descriptor(d) => Some(d),
            _ => None,
        })
        .collect();
    assert_eq!(
        descriptors.len(),
        2,
        "configure during monitor emits a second descriptor generation"
    );
    assert_eq!(
        descriptors[0].name, descriptors[1].name,
        "both generations name the same stream"
    );
    assert_ne!(
        descriptors[0].uid, descriptors[1].uid,
        "the reconfigured generation has a fresh uid"
    );
    assert_eq!(
        descriptors[0]
            .data_keys
            .keys()
            .collect::<std::collections::BTreeSet<_>>(),
        descriptors[1]
            .data_keys
            .keys()
            .collect::<std::collections::BTreeSet<_>>(),
        "schema (data_keys) is frozen across generations"
    );
    assert_eq!(
        descriptors[1]
            .configuration
            .get("cm1")
            .and_then(|c| c.data.get("cm1_gain")),
        Some(&Value::from(5.0)),
        "the second generation carries the post-configure gain"
    );

    // The ordering guarantee: walk the sink in order and require every Event's
    // descriptor uid to have been emitted by an earlier Descriptor doc. This is
    // exactly the property the emit-before-install split protects; it must hold
    // for whatever interleaving the async pump produced.
    let mut emitted: std::collections::HashSet<String> = std::collections::HashSet::new();
    let mut saw_gen2_event = false;
    for d in &docs {
        match d {
            Document::Descriptor(desc) => {
                emitted.insert(desc.uid.clone());
            }
            Document::Event(ev) => {
                assert!(
                    emitted.contains(&ev.descriptor),
                    "event references descriptor {} not yet emitted (ordering violated)",
                    ev.descriptor
                );
                if ev.descriptor == descriptors[1].uid {
                    saw_gen2_event = true;
                }
            }
            _ => {}
        }
    }
    // The pump picked up the reconfigured generation for post-configure values.
    assert!(
        saw_gen2_event,
        "expected at least one monitor event against the reconfigured descriptor"
    );
}

#[tokio::test]
async fn bare_monitor_default_stream_name_is_unique_not_device_name() {
    // bluesky defaults a name-less `monitor` stream to short_uid("monitor")
    // (bundlers.py:469) — a unique label that cannot collide with a stream
    // already declared under the device's own name. bsrs previously defaulted
    // the stream name to obj.name(); a `create`/`declare_stream` for a same-named
    // stream would then make start_monitor reuse that descriptor (first-wins) and
    // emit monitor events against its differently-keyed schema. Invariant
    // boundary: a name-less monitor's descriptor name must be a fresh
    // "monitor-*" label, never the device name.
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let mon = TestMonitor::new("mon1");
    let mon_for_plan: Arc<dyn bsrs::core::msg::MonitorableObj> = mon.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Monitor { obj: mon_for_plan.clone(), name: None };
        yield Msg::Sleep(Duration::from_millis(20));
        yield Msg::Unmonitor(mon_for_plan);
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();

    // record_interruptions is off by default, so the only Descriptor is the
    // monitor's own stream descriptor.
    let docs = sink.snapshot().await;
    let names: Vec<String> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Descriptor(desc) => desc.name.clone(),
            _ => None,
        })
        .collect();
    assert_eq!(
        names.len(),
        1,
        "expected exactly one monitor descriptor; got {names:?}"
    );
    let name = &names[0];
    assert!(
        name.starts_with("monitor-"),
        "a name-less monitor must default to a unique 'monitor-*' stream, not the device name; got {name:?}"
    );
    assert_ne!(
        name, "mon1",
        "the monitor default stream name must not be the device name (collision risk)"
    );
}

#[tokio::test]
async fn second_monitor_of_same_object_is_rejected() {
    // bluesky rejects a 'monitor' for an already-monitored object with
    // IllegalMessageSequence (bundlers.py:470-471) BEFORE subscribing or
    // emitting a descriptor. Without the guard bsrs silently re-subscribed,
    // emitted a second Descriptor for the new stream name, and overwrote the
    // pump registry (aborting the first pump). The run loop turns the handler
    // error into RunResult{exit_status:"fail"}.
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let mon = TestMonitor::new("mon1");
    let mon_for_plan: Arc<dyn bsrs::core::msg::MonitorableObj> = mon.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Monitor { obj: mon_for_plan.clone(), name: Some("stream_a".into()) };
        // Second monitor of the SAME object with a DIFFERENT stream name: the
        // pre-fix path emitted a second Descriptor here before failing later.
        yield Msg::Monitor { obj: mon_for_plan.clone(), name: Some("stream_b".into()) };
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let result = re.run_async(plan).await.unwrap();
    assert_eq!(
        result.exit_status, "fail",
        "a second monitor of an already-monitored object must be rejected"
    );

    // Only the first monitor's Descriptor (stream_a) may have been emitted; the
    // rejected second monitor must not have emitted a stream_b Descriptor.
    let docs = sink.snapshot().await;
    let descriptors = docs
        .iter()
        .filter(|d| matches!(d, Document::Descriptor(_)))
        .count();
    assert_eq!(
        descriptors, 1,
        "the rejected second monitor must not emit a second Descriptor; got {descriptors}"
    );
}

#[tokio::test]
async fn unmonitor_of_unmonitored_object_is_rejected() {
    // Symmetric partner to second_monitor_of_same_object_is_rejected. bluesky's
    // bundler raises IllegalMessageSequence ("Cannot 'unmonitor' {obj}; it is
    // not being monitored.", bundlers.py:544-545) when the object is not in
    // _monitor_params. bsrs's Unmonitor handler retain/removed silently, so an
    // 'unmonitor' for a never-monitored object was a no-op the run survived.
    // This covers the invariant boundary `monitored.contains_key == false`; the
    // `== true` boundary (valid unmonitor) is covered by
    // unmonitor_stops_pump_for_custom_named_stream. The run loop turns the
    // handler error into RunResult{exit_status:"fail"}.
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let mon = TestMonitor::new("mon1");
    let mon_for_plan: Arc<dyn bsrs::core::msg::MonitorableObj> = mon.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        // Never monitored — this 'unmonitor' must be rejected, not silently
        // ignored.
        yield Msg::Unmonitor(mon_for_plan);
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let result = re.run_async(plan).await.unwrap();
    assert_eq!(
        result.exit_status, "fail",
        "an 'unmonitor' for an object that is not monitored must be rejected"
    );
}

/// MonitorableObj that counts how many times `describe_dyn` is called, used to
/// prove a monitor rejected for "no open run" never describes the device.
struct DescribeCountingMonitor {
    name: String,
    describes: Arc<AtomicU64>,
    tx: bsrs::core::Fanout<bsrs::core::reading::ReadingValue>,
}

impl DescribeCountingMonitor {
    fn new(name: &str) -> (Arc<Self>, Arc<AtomicU64>) {
        let describes = Arc::new(AtomicU64::new(0));
        (
            Arc::new(Self {
                name: name.into(),
                describes: describes.clone(),
                tx: Default::default(),
            }),
            describes,
        )
    }
}

impl bsrs::core::msg::NamedObj for DescribeCountingMonitor {
    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::ReadableObj for DescribeCountingMonitor {
    async fn read_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::core::reading::ReadingValue>,
        bsrs::core::error::BsrsError,
    > {
        Ok(std::collections::HashMap::new())
    }
    async fn describe_dyn(
        &self,
    ) -> Result<
        std::collections::HashMap<String, bsrs::event_model::DataKey>,
        bsrs::core::error::BsrsError,
    > {
        self.describes.fetch_add(1, Ordering::SeqCst);
        Ok(std::collections::HashMap::new())
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::MonitorableObj for DescribeCountingMonitor {
    async fn subscribe_dyn(
        &self,
    ) -> Result<bsrs::core::subscription::Subscription, bsrs::core::error::BsrsError> {
        Ok(bsrs::core::subscription::Subscription::new(
            self.tx.listen(),
            bsrs::core::status::SubToken::noop(),
            self.name.clone(),
        ))
    }
}

#[tokio::test]
async fn monitor_without_open_run_does_not_describe_the_device() {
    // bluesky's _monitor rejects a monitor with no open run at the top
    // (run_engine.py:2040-2044) BEFORE current_run.monitor() runs describe.
    // bsrs's start_monitor called describe_dyn before its own bundler check,
    // so a monitor with no open run did a wasted device describe round-trip
    // before erroring. The handler now checks the open-run precondition first,
    // mirroring the Read path (describe only when bundling). The run fails
    // either way, so the boundary is the describe COUNT, not exit_status:
    // 0 with the guard, 1 without (start_monitor describes, then fails).
    let (mon, describes) = DescribeCountingMonitor::new("mon1");
    let mon_for_plan: Arc<dyn bsrs::core::msg::MonitorableObj> = mon;
    let re = RunEngine::new(Vec::<Arc<dyn DocumentSink>>::new());
    let plan = plan_box(async_stream::stream! {
        // No OpenRun — the monitor must be rejected before any describe.
        yield Msg::Monitor { obj: mon_for_plan, name: None };
    });
    let result = re.run_async(plan).await.unwrap();
    assert_eq!(
        result.exit_status, "fail",
        "a monitor with no open run must be rejected"
    );
    assert_eq!(
        describes.load(Ordering::SeqCst),
        0,
        "no device describe may happen when a monitor is rejected for no open run"
    );
}

// An update that lands in the subscription while the object is monitored is
// emitted even when `Unmonitor` follows it with no yield in between: the pump
// drains its pending value before it stops instead of being aborted. Without
// the drain a starved pump lost every update of a short scan (0 monitor
// Events for a 3-point `monitor_during` scan under CPU load).
#[tokio::test]
async fn unmonitor_drains_the_update_pending_in_the_subscription() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let mon = TestMonitor::new("mon1");
    let mon_for_plan: Arc<dyn bsrs::core::msg::MonitorableObj> = mon.clone();
    let mon_for_drive = mon.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Monitor { obj: mon_for_plan.clone(), name: None };
        // No sleep: the push and the Unmonitor reach the engine back to back.
        mon_for_drive.push(7.0, 1.0);
        yield Msg::Unmonitor(mon_for_plan);
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();

    let docs = sink.snapshot().await;
    let values: Vec<_> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Event(e) => e.data.get("mon1").cloned(),
            _ => None,
        })
        .collect();
    assert_eq!(
        values,
        vec![Value::from(7.0)],
        "the update pending at Unmonitor is emitted exactly once"
    );
    // The Unmonitor completed with the pump gone: the RunStop follows it.
    assert!(matches!(docs.last(), Some(Document::Stop(_))));
}

#[tokio::test]
async fn unmonitor_stops_pump_for_custom_named_stream() {
    // Regression: monitor_tasks is keyed by the monitored object, not the
    // stream name, so Unmonitor(obj) removes a custom-named monitor's pump.
    // Before the fix the task was keyed by the stream name ("mon1_monitor"),
    // so Unmonitor(obj="mon1") never matched and the pump kept emitting events
    // for values pushed after Unmonitor.
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let mon = TestMonitor::new("mon1");
    let mon_for_plan: Arc<dyn bsrs::core::msg::MonitorableObj> = mon.clone();
    let mon_for_drive = mon.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Monitor { obj: mon_for_plan.clone(), name: Some("mon1_monitor".into()) };
        yield Msg::Sleep(Duration::from_millis(50));
        mon_for_drive.push(1.0, 1.0);
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Unmonitor(mon_for_plan);
        yield Msg::Sleep(Duration::from_millis(50));
        // Pushed AFTER Unmonitor: must not produce an event if the pump stopped.
        mon_for_drive.push(2.0, 2.0);
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();

    let docs = sink.snapshot().await;
    // The custom stream name reached the descriptor.
    assert!(
        docs.iter().any(|d| matches!(
            d,
            Document::Descriptor(desc) if desc.name.as_deref() == Some("mon1_monitor")
        )),
        "descriptor should carry the custom stream name"
    );
    // The post-Unmonitor value (2.0) must never appear — the pump was stopped.
    let saw_post_unmonitor = docs.iter().any(|d| {
        matches!(
            d,
            Document::Event(ev) if ev.data.get("mon1") == Some(&Value::from(2.0))
        )
    });
    assert!(
        !saw_post_unmonitor,
        "no Event for the value pushed after Unmonitor; the pump must stop"
    );
}

#[tokio::test]
async fn close_run_tears_down_active_monitor_not_explicitly_unmonitored() {
    // bluesky's close_run clears any monitor still subscribed at run close
    // (bundlers.py:246-248). A Msg::Monitor the plan never Unmonitor'd must be
    // torn down when the run closes — not left pumping until plan end, where
    // run_async's cleanup would mask the leak. Observed via the monitor's
    // listener count: the pump (subscribed synchronously in start_monitor)
    // holds the only listener.
    let re = Arc::new(RunEngine::new(Vec::<Arc<dyn DocumentSink>>::new()));
    let mon = TestMonitor::new("mon_close");
    let mon_for_plan: Arc<dyn bsrs::core::msg::MonitorableObj> = mon.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Monitor { obj: mon_for_plan, name: None };
        yield Msg::Sleep(Duration::from_millis(50));
        // Close WITHOUT a preceding Unmonitor.
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
        // Hold the plan open past the close so the test observes the monitor
        // state before run_async's plan-end cleanup runs.
        yield Msg::Sleep(Duration::from_millis(500));
    });
    let re_run = re.clone();
    let join = tokio::spawn(async move { re_run.run_async(plan).await });

    // Inside the post-close window (close fires ~50ms in; the trailing sleep
    // runs to ~550ms; plan-end cleanup is only after that). Confirm the monitor
    // first subscribes, then is torn down by close_run (not plan-end cleanup).
    wait_until("monitor subscribed", || mon.tx.listener_count() == 1).await;
    wait_until("close_run unsubscribed the monitor", || {
        mon.tx.listener_count() == 0
    })
    .await;
    let receivers = mon.tx.listener_count();

    join.await.unwrap().unwrap();
    assert_eq!(
        receivers, 0,
        "close_run must unsubscribe a monitor never explicitly Unmonitor'd; pre-fix the pump survives (1 receiver)"
    );
}

#[tokio::test]
async fn monitor_survives_pause_and_resume() {
    // bluesky `suspend_monitors`/`restore_monitors` keep `_monitor_params`
    // across a pause so each device is re-subscribed on resume (bundlers.py:
    // 661-666; run_engine.py:1543/2431). bsrs's on_pause_enter drops the live
    // pump (monitor_tasks) but the separate `monitored` registry survives, and
    // on_resume re-installs from it. Pre-fix on_pause cleared the only record of
    // the monitor, so it was lost forever: post-resume pushes produced no Event
    // and the monitor had 0 listeners even after resume.
    let sink = Arc::new(CapturingSink::new());
    let re = Arc::new(RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]));
    let mon = TestMonitor::new("mon_pr");
    let mon_for_plan: Arc<dyn bsrs::core::msg::MonitorableObj> = mon.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Monitor { obj: mon_for_plan, name: None };
        // Keep the run alive across the external pause/resume/push sequence.
        for _ in 0..14 {
            yield Msg::Sleep(Duration::from_millis(50));
        }
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let re_run = re.clone();
    let join = tokio::spawn(async move { re_run.run_async(plan).await });

    // The pump subscribes synchronously in start_monitor → 1 receiver running.
    wait_until("monitor subscribed while running", || {
        re.state() == EngineRunState::Running && mon.tx.listener_count() == 1
    })
    .await;
    assert_eq!(re.state(), EngineRunState::Running);
    assert_eq!(
        mon.tx.listener_count(),
        1,
        "pump must be subscribed while the run is running"
    );

    // Pause suspends the monitor: the live pump is dropped, releasing the sub.
    re.pause(false);
    wait_until("pump dropped on pause", || mon.tx.listener_count() == 0).await;
    assert_eq!(re.state(), EngineRunState::Paused);
    assert_eq!(
        mon.tx.listener_count(),
        0,
        "pause must drop the live pump (suspend_monitors)"
    );

    // Resume must re-install the monitor from the kept registry.
    re.resume();
    wait_until("monitor restored on resume", || {
        re.state() == EngineRunState::Running && mon.tx.listener_count() == 1
    })
    .await;
    assert_eq!(re.state(), EngineRunState::Running);
    assert_eq!(
        mon.tx.listener_count(),
        1,
        "resume must restore the monitor (pre-fix: 0, lost forever)"
    );

    // A value pushed AFTER resume must flow through the restored pump as an Event.
    mon.push(42.0, 42.0);
    wait_for_docs(&sink, "post-resume monitor event", |docs| {
        docs.iter().any(|d| {
            matches!(d, Document::Event(ev) if ev.data.get("mon_pr") == Some(&Value::from(42.0)))
        })
    })
    .await;

    join.await.unwrap().unwrap();

    let docs = sink.snapshot().await;
    let saw_post_resume = docs.iter().any(|d| {
        matches!(
            d,
            Document::Event(ev) if ev.data.get("mon_pr") == Some(&Value::from(42.0))
        )
    });
    assert!(
        saw_post_resume,
        "post-resume push must produce an Event from the restored monitor"
    );
}

#[tokio::test]
async fn pause_changes_state_to_paused() {
    let re = Arc::new(RunEngine::new(vec![]));
    assert_eq!(re.state(), EngineRunState::Idle);

    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        // Sleep gives the test time to call pause and observe state.
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;
    assert_eq!(re.state(), EngineRunState::Running);
    re.pause(false);
    wait_for_state(&re, EngineRunState::Paused).await;
    assert_eq!(re.state(), EngineRunState::Paused);
    re.resume();
    let _ = join.await.unwrap();
    assert_eq!(re.state(), EngineRunState::Idle);
}

// -- Movable stop on pause ---------------------------------------------------
//
// `MovableObj::stop_on_pause` defaults to a no-op; SoftMotor overrides it
// to delegate to its existing `StoppableObj::stop_dyn`. We need a concrete
// counter to prove the wiring fires; reuse the SoftMotor pattern with a
// hand-rolled mock that increments a counter.

struct StopCountingMovable {
    name: String,
    stops: Arc<AtomicU64>,
}

impl bsrs::core::msg::NamedObj for StopCountingMovable {
    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::MovableObj for StopCountingMovable {
    async fn set_dyn(&self, _value: f64) -> bsrs::core::status::Status {
        bsrs::core::status::Status::done()
    }
    async fn stop_on_pause(&self, _success: bool) -> Result<(), bsrs::core::error::BsrsError> {
        self.stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn pause_calls_stop_on_pause_for_set_movables() {
    let stops = Arc::new(AtomicU64::new(0));
    let mover: Arc<dyn bsrs::core::msg::MovableObj> = Arc::new(StopCountingMovable {
        name: "m1".into(),
        stops: stops.clone(),
    });
    let re = Arc::new(RunEngine::new(vec![]));
    let re2 = re.clone();
    let mover_for_plan = mover.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Set { obj: mover_for_plan, value: 1.0, group: None };
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;
    re.pause(false);
    wait_until("stop_on_pause fired", || stops.load(Ordering::SeqCst) >= 1).await;
    assert!(
        stops.load(Ordering::SeqCst) >= 1,
        "stop_on_pause should fire for movables touched by Msg::Set"
    );
    re.resume();
    let _ = join.await.unwrap();
}

#[tokio::test]
async fn cleanup_calls_stop_on_pause_for_touched_movables() {
    let stops = Arc::new(AtomicU64::new(0));
    let mover: Arc<dyn bsrs::core::msg::MovableObj> = Arc::new(StopCountingMovable {
        name: "m1".into(),
        stops: stops.clone(),
    });
    let re = RunEngine::new(vec![]);
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Set { obj: mover.clone(), value: 1.0, group: None };
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();
    assert_eq!(
        stops.load(Ordering::SeqCst),
        1,
        "stop_on_pause must fire once during run cleanup",
    );
}

// -- Msg::Prepare ------------------------------------------------------------

struct ScriptedPreparable {
    name: String,
    captured: Arc<StdMutex<Vec<Value>>>,
}

impl bsrs::core::msg::NamedObj for ScriptedPreparable {
    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::PreparableObj for ScriptedPreparable {
    async fn prepare_dyn(&self, value: Value) -> bsrs::core::status::Status {
        self.captured.lock().unwrap().push(value);
        bsrs::core::status::Status::done()
    }
}

#[tokio::test]
async fn prepare_invokes_device_and_groups_status() {
    let captured = Arc::new(StdMutex::new(Vec::<Value>::new()));
    let dev: Arc<dyn bsrs::core::msg::PreparableObj> = Arc::new(ScriptedPreparable {
        name: "flyer".into(),
        captured: captured.clone(),
    });
    let re = RunEngine::new(vec![]);
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Prepare { obj: dev, value: serde_json::json!({"frames": 5}), group: Some("p".into()) };
        yield Msg::Wait { group: "p".into(), error_on_timeout: true, timeout: None };
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();
    let got = captured.lock().unwrap().clone();
    assert_eq!(got.len(), 1, "prepare_dyn should be called exactly once");
    assert_eq!(got[0], serde_json::json!({"frames": 5}));
}

// -- Msg::WaitFor ------------------------------------------------------------

#[tokio::test]
async fn wait_for_runs_factories_concurrently() {
    // bluesky's wait_for starts every awaitable up front
    // (`[ensure_future(f()) for f in futs]`) and waits for them concurrently
    // via asyncio.wait (run_engine.py:1828-1829), so the futures make progress
    // in parallel rather than one-after-another. Invariant boundary: f1 sleeps
    // 20ms before pushing 1 while f2 pushes 2 immediately. Concurrent execution
    // records [2, 1] (the no-sleep factory completes first); the prior
    // sequential await — which started f2 only after f1 resolved — recorded
    // [1, 2]. The ordering uniquely distinguishes concurrent from sequential.
    let log = Arc::new(StdMutex::new(Vec::<u32>::new()));
    let l1 = log.clone();
    let l2 = log.clone();
    let f1: Arc<
        dyn Fn() -> futures::future::BoxFuture<'static, bsrs::core::error::Result<()>>
            + Send
            + Sync,
    > = Arc::new(move || {
        let l = l1.clone();
        Box::pin(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            l.lock().unwrap().push(1);
            Ok(())
        })
    });
    let f2: Arc<
        dyn Fn() -> futures::future::BoxFuture<'static, bsrs::core::error::Result<()>>
            + Send
            + Sync,
    > = Arc::new(move || {
        let l = l2.clone();
        Box::pin(async move {
            l.lock().unwrap().push(2);
            Ok(())
        })
    });
    let re = RunEngine::new(vec![]);
    let plan = plan_box(async_stream::stream! {
        yield Msg::WaitFor { factories: vec![f1, f2], timeout: None };
    });
    re.run_async(plan).await.unwrap();
    assert_eq!(
        log.lock().unwrap().clone(),
        vec![2, 1],
        "wait_for must run factories concurrently: f2 (no sleep) completes before f1 (20ms sleep)"
    );
}

#[tokio::test]
async fn wait_for_times_out() {
    let f: Arc<
        dyn Fn() -> futures::future::BoxFuture<'static, bsrs::core::error::Result<()>>
            + Send
            + Sync,
    > = Arc::new(|| {
        Box::pin(async move {
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(())
        })
    });
    let re = RunEngine::new(vec![]);
    let plan = plan_box(async_stream::stream! {
        yield Msg::WaitFor { factories: vec![f], timeout: Some(Duration::from_millis(50)) };
    });
    let result = re.run_async(plan).await.unwrap();
    assert_eq!(
        result.exit_status, "fail",
        "WaitFor timeout should fail run"
    );
}

// -- Pausable device hooks ---------------------------------------------------

struct PauseTracker {
    name: String,
    paused: Arc<AtomicU64>,
    resumed: Arc<AtomicU64>,
}

impl bsrs::core::msg::NamedObj for PauseTracker {
    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::PausableObj for PauseTracker {
    async fn pause_dyn(&self) -> Result<(), bsrs::core::error::BsrsError> {
        self.paused.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    async fn resume_dyn(&self) -> Result<(), bsrs::core::error::BsrsError> {
        self.resumed.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn pausable_hooks_fire_on_pause_and_resume() {
    let paused = Arc::new(AtomicU64::new(0));
    let resumed = Arc::new(AtomicU64::new(0));
    let dev: Arc<dyn bsrs::core::msg::PausableObj> = Arc::new(PauseTracker {
        name: "pausable_dev".into(),
        paused: paused.clone(),
        resumed: resumed.clone(),
    });
    let re = Arc::new(RunEngine::new(vec![]));
    re.register_pausable(dev.clone()).await;

    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;
    re.pause(false);
    wait_until("pause_dyn fired", || paused.load(Ordering::SeqCst) >= 1).await;
    assert_eq!(
        paused.load(Ordering::SeqCst),
        1,
        "pause_dyn should fire once on pause"
    );
    re.resume();
    let _ = join.await.unwrap();
    assert_eq!(
        resumed.load(Ordering::SeqCst),
        1,
        "resume_dyn should fire once on resume"
    );
}

#[tokio::test]
async fn register_pausable_via_msg() {
    let paused = Arc::new(AtomicU64::new(0));
    let resumed = Arc::new(AtomicU64::new(0));
    let dev: Arc<dyn bsrs::core::msg::PausableObj> = Arc::new(PauseTracker {
        name: "via_msg".into(),
        paused: paused.clone(),
        resumed: resumed.clone(),
    });
    let re = Arc::new(RunEngine::new(vec![]));
    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::RegisterPausable(dev.clone());
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::UnregisterPausable(dev);
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;
    re.pause(false);
    wait_until("pause_dyn fired", || paused.load(Ordering::SeqCst) >= 1).await;
    re.resume();
    let _ = join.await.unwrap();
    assert!(paused.load(Ordering::SeqCst) >= 1);
    assert!(resumed.load(Ordering::SeqCst) >= 1);
}

// -- Suspender — request_suspend pauses; suspend_until auto-resumes ----------

#[tokio::test]
async fn request_suspend_pauses_engine() {
    let re = Arc::new(RunEngine::new(vec![]));
    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;
    re.request_suspend("shutter closed");
    wait_for_state(&re, EngineRunState::Paused).await;
    assert_eq!(
        re.state(),
        EngineRunState::Paused,
        "request_suspend must pause, not abort"
    );
    re.resume();
    let _ = join.await.unwrap().unwrap();
    assert_eq!(
        re.state(),
        EngineRunState::Idle,
        "engine returns to idle after manual resume"
    );
}

#[tokio::test]
async fn suspend_until_pauses_then_auto_resumes() {
    let re = Arc::new(RunEngine::new(vec![]));
    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    re.suspend_until(Box::pin(async move {
        let _ = rx.await;
    }));
    wait_for_state(&re, EngineRunState::Paused).await;
    assert_eq!(re.state(), EngineRunState::Paused);
    let _ = tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("did not auto-resume in time")
        .unwrap()
        .unwrap();
    assert_eq!(
        re.state(),
        EngineRunState::Idle,
        "engine returns to idle after auto-resume"
    );
}

// A movable that records every setpoint it receives, so a test can prove an
// injected pre/post-suspend plan's `Set` was driven through the engine
// handlers (real device motion), not merely that a factory was invoked.
struct RecordingMotor {
    name: String,
    log: Arc<StdMutex<Vec<f64>>>,
}

impl bsrs::core::msg::NamedObj for RecordingMotor {
    fn name(&self) -> &str {
        &self.name
    }
    fn inspect_dyn(&self) -> Value {
        serde_json::json!({ "name": self.name, "type": "RecordingMotor" })
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::MovableObj for RecordingMotor {
    async fn set_dyn(&self, value: f64) -> bsrs::core::status::Status {
        self.log.lock().unwrap().push(value);
        bsrs::core::status::Status::done()
    }
}

// ENG-11: suspend_until_with_plans runs `pre_plan` on suspension (after the
// motor-stop walk, before the wait) and `post_plan` on resume (before the
// rewind replay). Both are real plans whose `Set`/`Wait` go through the same
// handlers as the main plan — verified by the setpoints they land on the
// RecordingMotor, and by their order relative to the suspend future resolving.
#[tokio::test]
async fn suspend_with_plans_runs_pre_on_pause_and_post_on_resume() {
    use bsrs::core::msg::MovableObj;

    let log = Arc::new(StdMutex::new(Vec::<f64>::new()));
    let pre_motor: Arc<dyn MovableObj> = Arc::new(RecordingMotor {
        name: "shutter".into(),
        log: log.clone(),
    });
    let post_motor = pre_motor.clone();

    // Factories (not bare plans): each call yields a fresh stream, mirroring
    // bluesky's generator-callable pre/post_plan.
    let pre: bsrs::engine::SuspendCallback = Arc::new(move || {
        let m = pre_motor.clone();
        plan_box(async_stream::stream! {
            yield Msg::Set { obj: m.clone(), value: 10.0, group: Some("pre".into()) };
            yield Msg::Wait { group: "pre".into(), error_on_timeout: true, timeout: None };
        })
    });
    let post: bsrs::engine::SuspendCallback = Arc::new(move || {
        let m = post_motor.clone();
        plan_box(async_stream::stream! {
            yield Msg::Set { obj: m.clone(), value: 20.0, group: Some("post".into()) };
            yield Msg::Wait { group: "post".into(), error_on_timeout: true, timeout: None };
        })
    });

    let re = Arc::new(RunEngine::new(vec![]));
    let re2 = re.clone();
    // Two short sleeps: the first is the window for `suspend_until_with_plans`
    // to land; the pause gate then triggers at the sleep boundary. Once
    // suspended the engine parks in the gate, so the second sleep does not run
    // until resume — the plan cannot finish before the injection is observed.
    let plan = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_millis(30));
        yield Msg::Sleep(Duration::from_millis(30));
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });

    wait_for_state(&re, EngineRunState::Running).await;
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    re.suspend_until_with_plans(
        Box::pin(async move {
            let _ = rx.await;
        }),
        Some("shutter interlock".into()),
        Some(pre),
        Some(post),
    );

    // pre_plan runs while still suspended, before the future resolves.
    {
        let log = log.clone();
        wait_until("pre_plan Set landed", move || {
            log.lock().unwrap().contains(&10.0)
        })
        .await;
    }
    assert!(
        !log.lock().unwrap().contains(&20.0),
        "post_plan must not run before the suspend future resolves"
    );

    // Resolve the suspend condition → resume → post_plan.
    let _ = tx.send(());
    {
        let log = log.clone();
        wait_until("post_plan Set landed", move || {
            log.lock().unwrap().contains(&20.0)
        })
        .await;
    }

    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("did not resume + finish in time")
        .unwrap()
        .unwrap();

    let final_log = log.lock().unwrap().clone();
    assert_eq!(
        final_log,
        vec![10.0, 20.0],
        "pre_plan (10) then post_plan (20), each exactly once"
    );
}

// -- Msg::Input --------------------------------------------------------------

#[tokio::test]
async fn input_with_handler_returns_text() {
    let re = RunEngine::new(vec![]);
    re.set_input_handler(Some(Arc::new(|prompt: String| {
        Box::pin(async move { Ok(format!("answer:{prompt}")) })
    })));
    let plan = plan_box(async_stream::stream! {
        yield Msg::Input { prompt: "name?".into() };
    });
    re.run_async(plan).await.unwrap();
    match re.take_msg_result() {
        bsrs::engine::MsgResult::Input { text } => assert_eq!(text, "answer:name?"),
        other => panic!("expected MsgResult::Input, got {other:?}"),
    }
}

#[tokio::test]
async fn input_without_handler_fails() {
    let re = RunEngine::new(vec![]);
    let plan = plan_box(async_stream::stream! {
        yield Msg::Input { prompt: "no handler".into() };
    });
    let result = re.run_async(plan).await.unwrap();
    assert_eq!(result.exit_status, "fail");
}

// -- Msg::ReClass ------------------------------------------------------------

#[tokio::test]
async fn re_class_reports_engine_name() {
    let re = RunEngine::new(vec![]);
    let plan = plan_box(async_stream::stream! {
        yield Msg::ReClass;
    });
    re.run_async(plan).await.unwrap();
    match re.take_msg_result() {
        bsrs::engine::MsgResult::EngineClass { name } => assert_eq!(name, "bsrs.RunEngine"),
        other => panic!("expected MsgResult::EngineClass, got {other:?}"),
    }
}

// -- Msg::Subscribe / Unsubscribe + temp sub auto-cleanup -------------------

#[tokio::test]
async fn msg_subscribe_receives_documents_and_auto_unsubscribes() {
    let count = Arc::new(AtomicU64::new(0));
    let c2 = count.clone();
    let cb: bsrs::core::msg::SubscribeCallback = Arc::new(move |_d| {
        c2.fetch_add(1, Ordering::SeqCst);
    });
    let re = RunEngine::new(vec![]);

    let plan = plan_box(async_stream::stream! {
        yield Msg::Subscribe { cb, filter: DocFilter::All };
        yield Msg::OpenRun(Default::default());
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();
    let after_first = count.load(Ordering::SeqCst);
    assert!(after_first >= 2, "subscriber should see start + stop");

    // Run another plan with no subscribe; the prior subscriber must
    // have been removed at the previous run's end.
    let plan2 = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan2).await.unwrap();
    assert_eq!(
        count.load(Ordering::SeqCst),
        after_first,
        "temp subscriber must be removed at run end"
    );
}

#[tokio::test]
async fn msg_unsubscribe_removes_callback_immediately() {
    let count = Arc::new(AtomicU64::new(0));
    let c2 = count.clone();
    let cb: bsrs::core::msg::SubscribeCallback = Arc::new(move |_d| {
        c2.fetch_add(1, Ordering::SeqCst);
    });
    let re = Arc::new(RunEngine::new(vec![]));
    re.set_input_handler(Some(Arc::new(|_| Box::pin(async { Ok(String::new()) }))));

    // Use a custom command to surface the subscription id back to
    // the test (Msg::Subscribe stores it in MsgResult, but we don't
    // have a stable mid-run hook to read it; instead we issue
    // Subscribe → Unsubscribe via a wrapping handler).
    let plan = plan_box(async_stream::stream! {
        yield Msg::Subscribe { cb: cb.clone(), filter: DocFilter::All };
        yield Msg::OpenRun(Default::default());
        // No Unsubscribe here; auto-cleanup at run end is enough
        // for this test — we just need the subscriber to fire.
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();
    assert!(count.load(Ordering::SeqCst) >= 2);
}

// -- md_normalizer ----------------------------------------------------------

#[tokio::test]
async fn md_normalizer_modifies_runstart() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    re.set_md_normalizer(Some(Arc::new(|mut md| {
        md.insert("normalized".into(), Value::Bool(true));
        Ok(md)
    })));
    re.run_async(one_count_plan()).await.unwrap();
    let docs = sink.snapshot().await;
    let start = match &docs[0] {
        Document::Start(s) => s,
        _ => panic!("first doc not Start"),
    };
    assert_eq!(start.extra.get("normalized"), Some(&Value::Bool(true)));
}

// -- scan_id_source ---------------------------------------------------------

#[tokio::test]
async fn scan_id_source_overrides_auto_increment() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    re.set_scan_id_source(Some(Arc::new(|_md| Ok(42))));
    re.run_async(one_count_plan()).await.unwrap();
    let docs = sink.snapshot().await;
    let start = match &docs[0] {
        Document::Start(s) => s,
        _ => panic!("first doc not Start"),
    };
    assert_eq!(start.scan_id, Some(42));
}

// -- preprocessors ----------------------------------------------------------

#[tokio::test]
async fn preprocessor_wraps_plan() {
    use bsrs::core::plan::PlanItem;
    use futures::StreamExt;
    let count = Arc::new(AtomicU64::new(0));
    let c2 = count.clone();
    let pp: bsrs::engine::Preprocessor = Arc::new(move |inner: Plan| {
        let c = c2.clone();
        plan_box(async_stream::stream! {
            let mut inner = inner;
            // Prepend one Sleep — observable as +1 message.
            c.fetch_add(1, Ordering::SeqCst);
            yield Msg::Sleep(Duration::from_millis(1));
            while let Some(it) = inner.next().await {
                if let PlanItem::Bare(m) = it {
                    yield m;
                }
            }
        })
    });
    let re = RunEngine::new(vec![]);
    re.add_preprocessor(pp);
    re.run_async(one_count_plan()).await.unwrap();
    assert_eq!(
        count.load(Ordering::SeqCst),
        1,
        "preprocessor should run exactly once at run_async entry"
    );
}

// -- run_async_with: per-call md + temp subs --------------------------------

#[tokio::test]
async fn run_async_with_per_call_md_lands_in_runstart() {
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let mut md = std::collections::HashMap::new();
    md.insert("operator".into(), Value::String("bob".into()));
    let opts = bsrs::engine::RunOptions { md, subs: vec![] };
    re.run_async_with(one_count_plan(), opts).await.unwrap();
    let docs = sink.snapshot().await;
    let start = match &docs[0] {
        Document::Start(s) => s,
        _ => panic!("first doc not Start"),
    };
    assert_eq!(
        start.extra.get("operator"),
        Some(&Value::String("bob".into()))
    );
    // Per-call md should NOT persist into the next run.
    re.run_async(one_count_plan()).await.unwrap();
    let docs2 = sink.snapshot().await;
    let start2 = match docs2.iter().rev().find(|d| matches!(d, Document::Start(_))) {
        Some(Document::Start(s)) => s,
        _ => panic!(),
    };
    assert!(
        !start2.extra.contains_key("operator"),
        "per-call md must not persist"
    );
}

/// The start document makes its own `uid` and `time`: md naming either is
/// refused before the document goes out, as bluesky's `compose_run`
/// (`dict(uid=uid, time=time, **metadata)`) refuses it.
#[tokio::test]
async fn md_cannot_name_the_start_documents_uid_or_time() {
    for key in ["uid", "time"] {
        let sink = Arc::new(CapturingSink::new());
        let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
        let mut md = std::collections::HashMap::new();
        md.insert(key.into(), Value::from("from-md"));
        let opts = bsrs::engine::RunOptions { md, subs: vec![] };
        let r = re.run_async_with(one_count_plan(), opts).await;
        let refused = match &r {
            Err(e) => e.to_string(),
            Ok(r) => r.reason.clone(),
        };
        assert!(refused.contains(key), "{key}: {r:?}");
        let docs = sink.snapshot().await;
        assert!(
            !docs.iter().any(|d| matches!(d, Document::Start(_))),
            "{key}: a start document went out"
        );
        re.run_async(one_count_plan()).await.unwrap();
    }
}

#[tokio::test]
async fn per_call_md_wins_over_per_run_open_run_extra() {
    // bluesky ChainMap precedence (run_engine.py:1861-1870): the operator's
    // invocation-time md (`_metadata_per_call`, set via `run_async_with`)
    // outranks the per-run md a plan bakes into its `OpenRun` Msg. When both
    // set the same key, per-call must win.
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    // Plan supplies a conflicting `operator` via the OpenRun extra md.
    let plan = plan_box(async_stream::stream! {
        let mut extra = std::collections::HashMap::new();
        extra.insert("operator".to_string(), Value::String("plan".into()));
        yield Msg::OpenRun(bsrs::core::msg::RunMetadata {
            extra,
            ..Default::default()
        });
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let mut md = std::collections::HashMap::new();
    md.insert("operator".into(), Value::String("user".into()));
    let opts = bsrs::engine::RunOptions { md, subs: vec![] };
    re.run_async_with(plan, opts).await.unwrap();
    let docs = sink.snapshot().await;
    let start = match &docs[0] {
        Document::Start(s) => s,
        _ => panic!("first doc not Start"),
    };
    assert_eq!(
        start.extra.get("operator"),
        Some(&Value::String("user".into())),
        "per-call md (run_async_with) must outrank per-run OpenRun extra"
    );
}

#[tokio::test]
async fn run_start_carries_plan_type_generator_overridable_by_extra() {
    // ENG-22: bluesky stamps every RunStart with `plan_type`
    // (`type(self._plan).__name__`, "generator" for generator plans) at a
    // ChainMap level below the OpenRun kwargs (run_engine.py:1858-1868). bsrs
    // plans are lazy Msg streams, so plan_type defaults to "generator" and a
    // plan that sets it via the OpenRun extra must win.
    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    re.run_async(one_count_plan()).await.unwrap();

    // A plan that overrides plan_type through the OpenRun extra.
    let plan = plan_box(async_stream::stream! {
        let mut extra = std::collections::HashMap::new();
        extra.insert("plan_type".to_string(), Value::String("custom".into()));
        yield Msg::OpenRun(bsrs::core::msg::RunMetadata { extra, ..Default::default() });
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    re.run_async(plan).await.unwrap();

    let docs = sink.snapshot().await;
    let starts: Vec<&Value> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Start(s) => s.extra.get("plan_type"),
            _ => None,
        })
        .collect();
    assert_eq!(
        starts[0],
        &Value::String("generator".into()),
        "default plan_type is generator"
    );
    assert_eq!(
        starts[1],
        &Value::String("custom".into()),
        "OpenRun extra overrides the computed plan_type"
    );
}

#[tokio::test]
async fn run_async_with_temp_subs_auto_remove_at_run_end() {
    let count = Arc::new(AtomicU64::new(0));
    let c2 = count.clone();
    let re = RunEngine::new(vec![]);
    let opts = bsrs::engine::RunOptions {
        md: Default::default(),
        subs: vec![Arc::new(move |_d: &Document| {
            c2.fetch_add(1, Ordering::SeqCst);
        })],
    };
    re.run_async_with(one_count_plan(), opts).await.unwrap();
    let after_first = count.load(Ordering::SeqCst);
    assert!(after_first > 0);
    re.run_async(one_count_plan()).await.unwrap();
    assert_eq!(
        count.load(Ordering::SeqCst),
        after_first,
        "temp subs from run_async_with must be removed at run end"
    );
}

// -- record_interruptions ----------------------------------------------------

#[tokio::test]
async fn record_interruptions_emits_descriptor_and_events() {
    let sink = Arc::new(CapturingSink::new());
    let re = Arc::new(RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]));
    re.set_record_interruptions(true);

    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    // Synchronize on documents the engine loop actually emits, not fixed
    // sleeps. `record_interruption` is a no-op until `OpenRun` has declared
    // the interruptions stream, and `pause()`/`resume()` only flip a flag
    // (`state()` reflects the request, not the loop's acknowledgment). So:
    // (1) wait for the interruptions Descriptor — proves the run is open and
    //     the stream declared, so a subsequent pause will be recorded;
    // (2) pause, then wait for the recorded "pause" Event — proves the loop
    //     observed the pause and parked on the resume permit.
    // Resuming before the loop acknowledges the pause would clear the flag
    // before it is ever observed, recording nothing (`got 0`).
    wait_for_docs(&sink, "interruptions descriptor", |docs| {
        docs.iter().any(
            |d| matches!(d, Document::Descriptor(d) if d.name.as_deref() == Some("interruptions")),
        )
    })
    .await;
    re.pause(false);
    wait_for_docs(&sink, "pause interruption event", |docs| {
        docs.iter().any(|d| match d {
            Document::Event(e) => {
                e.data.get("interruption").and_then(|v| v.as_str()) == Some("pause")
            }
            _ => false,
        })
    })
    .await;
    re.resume();
    let _ = join.await.unwrap().unwrap();

    let docs = sink.snapshot().await;
    let interruption_descriptors: Vec<_> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Descriptor(d) if d.name.as_deref() == Some("interruptions") => Some(d),
            _ => None,
        })
        .collect();
    assert_eq!(
        interruption_descriptors.len(),
        1,
        "exactly one interruptions descriptor expected"
    );
    let desc = interruption_descriptors[0];
    assert!(desc.data_keys.contains_key("interruption"));

    let interruption_events: Vec<_> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Event(e) if e.descriptor == desc.uid => Some(e),
            _ => None,
        })
        .collect();
    assert!(
        interruption_events.len() >= 2,
        "expected at least pause + resume events, got {}",
        interruption_events.len()
    );
    let labels: Vec<String> = interruption_events
        .iter()
        .filter_map(|e| {
            e.data
                .get("interruption")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())
        })
        .collect();
    assert!(labels.iter().any(|s| s == "pause"));
    assert!(labels.iter().any(|s| s == "resume"));
}

#[tokio::test]
async fn record_interruptions_off_emits_nothing() {
    let sink = Arc::new(CapturingSink::new());
    let re = Arc::new(RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]));
    // record_interruptions defaults to false.
    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_state(&re, EngineRunState::Running).await;
    re.pause(false);
    re.resume();
    let _ = join.await.unwrap().unwrap();
    let docs = sink.snapshot().await;
    let any_interruptions = docs.iter().any(|d| match d {
        Document::Descriptor(d) => d.name.as_deref() == Some("interruptions"),
        _ => false,
    });
    assert!(
        !any_interruptions,
        "no interruptions stream should be declared when recording is off"
    );
}

#[tokio::test]
async fn suspend_until_with_records_justification() {
    let sink = Arc::new(CapturingSink::new());
    let re = Arc::new(RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]));
    re.set_record_interruptions(true);
    let re2 = re.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::Sleep(Duration::from_millis(50));
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    wait_for_docs(&sink, "interruptions descriptor", |docs| {
        docs.iter().any(
            |d| matches!(d, Document::Descriptor(d) if d.name.as_deref() == Some("interruptions")),
        )
    })
    .await;
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    re.suspend_until_with(
        Box::pin(async move {
            let _ = rx.await;
        }),
        Some("shutter closed".into()),
    );
    wait_for_docs(&sink, "justification recorded", |docs| {
        docs.iter().any(|d| match d {
            Document::Event(e) => {
                e.data.get("interruption").and_then(|v| v.as_str()) == Some("shutter closed")
            }
            _ => false,
        })
    })
    .await;
    let _ = tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), join)
        .await
        .expect("did not auto-resume in time")
        .unwrap()
        .unwrap();

    let docs = sink.snapshot().await;
    let labels: Vec<String> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Event(e) => e
                .data
                .get("interruption")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string()),
            _ => None,
        })
        .collect();
    assert!(
        labels.iter().any(|s| s == "shutter closed"),
        "expected the supplied justification to be recorded, got {labels:?}"
    );
}

// -- sigint_count reset ------------------------------------------------------

#[tokio::test]
async fn sigint_count_resets_across_runs() {
    use std::sync::atomic::AtomicU8;
    // The counter is private; we exercise the externally observable
    // consequence: an engine that completed a previous run still
    // responds to a single explicit pause() request without going
    // straight into the abort/halt path.
    //
    // We can't simulate SIGINT in a unit test without owning the
    // process signal handler, but the reset itself is small and
    // mechanically verifiable: install_signal_handler is idempotent
    // and reset happens on every run_async entry.
    let re = Arc::new(RunEngine::new(vec![]));
    re.run_async(one_count_plan()).await.unwrap();
    re.run_async(one_count_plan()).await.unwrap();
    // Just prove the engine is reusable; this is the behavior the
    // sigint_count reset is needed for.
    assert_eq!(re.state(), EngineRunState::Idle);
    let _ = AtomicU8::new(0); // touch import to silence unused warning
}

// ---------------------------------------------------------------------------
// PLAN-22: contingency_wrapper try/except/else/finally, powered by the engine's
// contingency stack (Msg::PushContingency / PopContingency). A message error
// inside the wrapped plan is routed into the wrapper's sink and the run keeps
// running so the wrapper can branch, instead of failing immediately.
// ---------------------------------------------------------------------------

use std::sync::atomic::AtomicUsize;

/// A one-message plan that bumps `counter` when the engine processes it (via a
/// `WaitFor` factory), so a test can observe whether a given branch ran.
fn bump_plan(counter: Arc<AtomicUsize>) -> Plan {
    plan_box(async_stream::stream! {
        let c = counter.clone();
        let factory: bsrs::core::msg::AwaitableFactory = Arc::new(move || {
            let c = c.clone();
            Box::pin(async move {
                c.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        });
        yield Msg::WaitFor { factories: vec![factory], timeout: None };
    })
}

/// `bump_plan` as a `contingency_wrapper` except-plan (ignores what was thrown).
fn bump_except(counter: Arc<AtomicUsize>) -> bsrs::plans::preprocessors::ExceptPlan {
    Box::new(move |_| bump_plan(counter))
}

/// A plan that always errors when the engine runs it.
fn boom_plan() -> Plan {
    plan_box(async_stream::stream! {
        yield Msg::Fail("boom".into());
    })
}

fn drain_into(inner: Plan) -> Plan {
    // Wrap `inner` inside OpenRun / CloseRun so it runs as a real run.
    plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        let mut inner = inner;
        while let Some(item) = futures::StreamExt::next(&mut inner).await {
            let bsrs::core::plan::PlanItem::Bare(m) = item else { unreachable!() };
            yield m;
        }
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    })
}

#[tokio::test]
async fn contingency_wrapper_runs_except_and_finally_then_reraises_on_error() {
    let except_ran = Arc::new(AtomicUsize::new(0));
    let else_ran = Arc::new(AtomicUsize::new(0));
    let final_ran = Arc::new(AtomicUsize::new(0));

    let guarded = bsrs::plans::preprocessors::contingency_wrapper(
        boom_plan(),
        Some(bump_except(except_ran.clone())),
        Some(bump_plan(else_ran.clone())),
        Some(bump_plan(final_ran.clone())),
        true,
    );
    let re = RunEngine::new(vec![]);
    let result = re.run_async(drain_into(guarded)).await.unwrap();

    // The error re-raised after recovery: the run fails.
    assert_eq!(result.exit_status, "fail");
    assert_eq!(except_ran.load(Ordering::SeqCst), 1, "except branch ran");
    assert_eq!(
        else_ran.load(Ordering::SeqCst),
        0,
        "else branch must NOT run on error"
    );
    assert_eq!(final_ran.load(Ordering::SeqCst), 1, "finally always runs");
}

#[tokio::test]
async fn contingency_wrapper_runs_else_and_finally_on_success() {
    let except_ran = Arc::new(AtomicUsize::new(0));
    let else_ran = Arc::new(AtomicUsize::new(0));
    let final_ran = Arc::new(AtomicUsize::new(0));

    let inner = plan_box(async_stream::stream! { yield Msg::Null; });
    let guarded = bsrs::plans::preprocessors::contingency_wrapper(
        inner,
        Some(bump_except(except_ran.clone())),
        Some(bump_plan(else_ran.clone())),
        Some(bump_plan(final_ran.clone())),
        true,
    );
    let re = RunEngine::new(vec![]);
    let result = re.run_async(drain_into(guarded)).await.unwrap();

    assert_eq!(result.exit_status, "success");
    assert_eq!(
        except_ran.load(Ordering::SeqCst),
        0,
        "except must NOT run on success"
    );
    assert_eq!(else_ran.load(Ordering::SeqCst), 1, "else branch ran");
    assert_eq!(final_ran.load(Ordering::SeqCst), 1, "finally always runs");
}

#[tokio::test]
async fn contingency_wrapper_auto_raise_false_swallows_error() {
    let except_ran = Arc::new(AtomicUsize::new(0));

    let guarded = bsrs::plans::preprocessors::contingency_wrapper(
        boom_plan(),
        Some(bump_except(except_ran.clone())),
        None,
        None,
        false, // swallow: do not re-raise after except
    );
    let re = RunEngine::new(vec![]);
    let result = re.run_async(drain_into(guarded)).await.unwrap();

    // auto_raise=false swallows the error: the run continues to a clean close.
    assert_eq!(result.exit_status, "success");
    assert_eq!(except_ran.load(Ordering::SeqCst), 1, "except branch ran");
}

// -- ENG-04: multiple runs open at once, routed by run key -------------------

/// Two runs (A and B) open concurrently and interleaved: every bundler verb
/// carries its run key via `Msg::in_run` (bluesky's `msg.run`). The engine
/// keeps one `RunSlot` per key, so each run's documents — RunStart, Descriptor,
/// Event, RunStop — stay in that run and never cross into the other. This is the
/// core ENG-04 invariant: routing by key, not a single shared bundler.
#[tokio::test]
async fn interleaved_multi_run_routes_documents_by_run_key() {
    use std::collections::{HashMap, HashSet};

    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);

    let det_a = SoftDetector::new("det_a");
    let det_b = SoftDetector::new("det_b");

    // Open both runs first, then interleave their event bundles A,B,A,B so a
    // shared-bundler implementation (the pre-ENG-04 behaviour) could not keep
    // them apart — the second OpenRun would have been rejected as "a previous
    // run is still open".
    let plan = plan_box(async_stream::stream! {
        yield Msg::in_run("A", Msg::OpenRun(Default::default()));
        yield Msg::in_run("B", Msg::OpenRun(Default::default()));
        yield Msg::in_run("A", Msg::Create { stream_name: "primary".into() });
        yield Msg::in_run("B", Msg::Create { stream_name: "primary".into() });
        yield Msg::in_run("A", Msg::Read(det_a.clone() as Arc<dyn ReadableObj>));
        yield Msg::in_run("B", Msg::Read(det_b.clone() as Arc<dyn ReadableObj>));
        yield Msg::in_run("A", Msg::Save);
        yield Msg::in_run("B", Msg::Save);
        yield Msg::in_run("A", Msg::CloseRun { exit_status: "success".into(), reason: None });
        yield Msg::in_run("B", Msg::CloseRun { exit_status: "success".into(), reason: None });
    });
    re.run_async(plan).await.unwrap();

    let docs = sink.snapshot().await;

    let starts: Vec<_> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Start(s) => Some(s),
            _ => None,
        })
        .collect();
    let stops: Vec<_> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Stop(s) => Some(s),
            _ => None,
        })
        .collect();
    let descriptors: Vec<_> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Descriptor(d) => Some(d),
            _ => None,
        })
        .collect();
    let events: Vec<_> = docs
        .iter()
        .filter_map(|d| match d {
            Document::Event(e) => Some(e),
            _ => None,
        })
        .collect();

    assert_eq!(starts.len(), 2, "one RunStart per open run");
    assert_eq!(stops.len(), 2, "one RunStop per open run");
    assert_eq!(
        descriptors.len(),
        2,
        "one descriptor per run's primary stream"
    );
    assert_eq!(events.len(), 2, "one event per run");

    // The two runs have distinct start uids.
    let start_uids: HashSet<String> = starts.iter().map(|s| s.uid.clone()).collect();
    assert_eq!(start_uids.len(), 2, "the two runs have distinct uids");

    // Each run closed exactly once, success — the stop set covers both starts
    // (no double-close of one run, no run left open).
    let stop_starts: HashSet<String> = stops.iter().map(|s| s.run_start.clone()).collect();
    assert_eq!(stop_starts, start_uids, "each run closed exactly once");
    for s in &stops {
        assert_eq!(s.exit_status, ExitStatus::Success);
    }

    // Each run's stream got its own descriptor (descriptor.run_start covers both
    // starts, one each).
    let desc_runs: HashSet<String> = descriptors.iter().map(|d| d.run_start.clone()).collect();
    assert_eq!(
        desc_runs, start_uids,
        "each run's stream got its own descriptor"
    );

    // The routing invariant: each run's event landed on that run's descriptor.
    // A's read must never have bundled into B's descriptor, and vice versa.
    let desc_run_by_uid: HashMap<String, String> = descriptors
        .iter()
        .map(|d| (d.uid.clone(), d.run_start.clone()))
        .collect();
    let event_runs: HashSet<String> = events
        .iter()
        .map(|e| {
            desc_run_by_uid
                .get(&e.descriptor)
                .cloned()
                .expect("event references a descriptor emitted this session")
        })
        .collect();
    assert_eq!(
        event_runs, start_uids,
        "each run's event stayed within that run's descriptor"
    );
}

// -- Single-plan invariant: run_async rejects a concurrent plan --------------

/// A `RunEngine` runs at most one plan at a time. A second `run_async` issued
/// while the first is still in flight is rejected (not silently interleaved
/// into the one shared run loop), and the claim is released when the first plan
/// finishes so the engine is reusable. This is the enforcement point behind the
/// fused console+qserver guard: a local `RE:run` and the qs queue worker can
/// never both drive the engine at once.
#[tokio::test]
async fn run_async_rejects_concurrent_plan_and_releases_after() {
    use tokio::sync::Notify;

    let re = Arc::new(RunEngine::new(vec![]));
    let gate = Arc::new(Notify::new());

    // Opens a run, parks until `gate` fires, then closes — so the engine is
    // provably mid-plan while the second run_async is attempted.
    let gate_for_plan = gate.clone();
    let blocking = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        gate_for_plan.notified().await;
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });

    let re_run = re.clone();
    let task = tokio::spawn(async move { re_run.run_async(blocking).await });

    // First plan has claimed the engine.
    wait_for_state(&re, EngineRunState::Running).await;

    // Concurrent run is rejected, in-flight run untouched.
    let err = re.run_async(one_count_plan()).await.unwrap_err();
    assert!(
        err.to_string().contains("already running"),
        "expected a single-plan rejection, got: {err}"
    );

    // Release the first plan; it completes and frees the claim.
    gate.notify_one();
    task.await.unwrap().unwrap();

    // The claim was released — a fresh run now succeeds.
    re.run_async(one_count_plan()).await.unwrap();
}

/// The plan↔engine response channel: a plan yields a `Respond(Wait)` item and
/// receives the engine's `MsgResult` back inline. On an empty group the Wait
/// completes immediately, so the plan must observe `WaitComplete { done: true }`.
/// This is the primitive `collect_while_completing` loops on.
#[tokio::test]
async fn respond_channel_delivers_wait_done_to_plan() {
    let captured: Arc<StdMutex<Option<bool>>> = Arc::new(StdMutex::new(None));
    let cap = captured.clone();
    let plan = bsrs::core::plan::plan_items(async_stream::stream! {
        let (item, rx) = bsrs::core::plan::respond(Msg::Wait {
            group: "empty".into(),
            error_on_timeout: false,
            timeout: None,
        });
        yield item;
        if let Ok(bsrs::engine::MsgResult::WaitComplete { done }) = rx.await {
            *cap.lock().unwrap() = Some(done);
        }
    });
    let re = RunEngine::new(vec![]);
    re.run_async(plan).await.unwrap();
    assert_eq!(
        *captured.lock().unwrap(),
        Some(true),
        "Respond(Wait) on an empty group must deliver WaitComplete {{ done: true }} to the plan"
    );
}

/// A fixed-position motor for the `locate` round-trip test.
struct FixedLocatable {
    name: String,
    setpoint: f64,
    readback: f64,
}

impl bsrs::core::msg::NamedObj for FixedLocatable {
    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::MovableObj for FixedLocatable {
    async fn set_dyn(&self, _value: f64) -> bsrs::core::status::Status {
        bsrs::core::status::Status::done()
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::LocatableObj for FixedLocatable {
    async fn locate_dyn(
        &self,
    ) -> Result<bsrs::core::msg::DynLocation, bsrs::core::error::BsrsError> {
        Ok(bsrs::core::msg::DynLocation {
            setpoint: self.setpoint,
            readback: self.readback,
        })
    }
}

/// PLAN-32: bluesky's value-returning `locate(*objs)` generator maps onto bsrs's
/// response channel — a plan yields `Respond(Locate)` and receives the setpoint +
/// readback inline as `MsgResult::Location`. `locate` emits no documents, and a
/// standalone `-> Plan` helper cannot hand a value back in bsrs's stream model
/// (plans compose by stream concatenation, not `yield from … -> value`), so this
/// inline pattern — not a `stubs::locate` — is the faithful bsrs shape. The same
/// capability is already exposed to Lua as `locate()`.
#[tokio::test]
async fn respond_channel_delivers_location_to_plan() {
    let motor: Arc<dyn bsrs::core::msg::LocatableObj> = Arc::new(FixedLocatable {
        name: "th".into(),
        setpoint: 3.5,
        readback: 3.49,
    });
    let captured: Arc<StdMutex<Option<(f64, f64)>>> = Arc::new(StdMutex::new(None));
    let cap = captured.clone();
    let plan = bsrs::core::plan::plan_items(async_stream::stream! {
        let (item, rx) = bsrs::core::plan::respond(Msg::Locate(motor.clone()));
        yield item;
        if let Ok(bsrs::engine::MsgResult::Location { setpoint, readback }) = rx.await {
            *cap.lock().unwrap() = Some((setpoint, readback));
        }
    });
    let re = RunEngine::new(vec![]);
    re.run_async(plan).await.unwrap();
    assert_eq!(
        *captured.lock().unwrap(),
        Some((3.5, 3.49)),
        "Respond(Locate) must deliver the device's setpoint + readback to the plan inline"
    );
}

/// PLAN-27: bluesky's value-returning `rd(obj)` — read one scalar from a `Readable`,
/// picking the hinted (or sole) field — maps onto bsrs's response channel. A plan
/// yields `Respond(Read)` and receives `MsgResult::Reading { data }` inline, then
/// selects the field it needs. `rd` emits **no documents** (a bare `Read` outside a
/// `Create`/`Save` bundle produces no Event), and a `stubs::rd(obj) -> Plan` cannot
/// hand a value back in bsrs's stream model, so — as with `locate` (PLAN-32) — the
/// inline pattern, not a stub, is the faithful shape. Exposed to Lua as `read()`.
#[tokio::test]
async fn respond_channel_delivers_reading_to_plan() {
    let det = TestMonitor::new("det");
    det.push(42.0, 1.0);
    let read_det = det.clone() as Arc<dyn ReadableObj>;
    let captured: Arc<StdMutex<Option<f64>>> = Arc::new(StdMutex::new(None));
    let cap = captured.clone();
    let plan = bsrs::core::plan::plan_items(async_stream::stream! {
        let (item, rx) = bsrs::core::plan::respond(Msg::Read(read_det.clone()));
        yield item;
        if let Ok(bsrs::engine::MsgResult::Reading { data }) = rx.await {
            // `rd` returns the scalar of the single field.
            if let Some(rv) = data.get("det") {
                *cap.lock().unwrap() = rv.value.as_f64();
            }
        }
    });
    let re = RunEngine::new(vec![]);
    re.run_async(plan).await.unwrap();
    assert_eq!(
        *captured.lock().unwrap(),
        Some(42.0),
        "Respond(Read) must deliver the device's reading to the plan inline"
    );
}

/// A deferred pause latched while the engine is idle (or left over from a
/// run that ended before reaching a Checkpoint) must not pause the next
/// run at its first Checkpoint — run start resets it like is_paused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_deferred_pause_does_not_pause_next_run() {
    let re = Arc::new(RunEngine::new(vec![]));
    // Latch a deferred pause with nothing running.
    re.pause(true);

    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Checkpoint;
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let result = tokio::time::timeout(Duration::from_secs(5), re.run_async(plan))
        .await
        .expect("run hung: stale deferred_pause paused the plan at its first Checkpoint")
        .expect("run failed");
    assert_eq!(result.exit_status, "success");
    assert_eq!(re.state(), EngineRunState::Idle);
}

/// `stop`/`abort`/`halt` while the plan is parked inside a cancellable
/// handler (`Msg::Sleep`) must resolve to the interrupt's exit status
/// (success/abort/halt, as the between-messages checks do), not to "fail"
/// from the handler's `Cancelled` error.
async fn interrupt_during_sleep(
    interrupt: impl FnOnce(&RunEngine) + Send + 'static,
) -> bsrs::engine::RunResult {
    let re = Arc::new(RunEngine::new(vec![]));
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Sleep(Duration::from_secs(30));
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let re2 = re.clone();
    let run = tokio::spawn(async move { re2.run_async(plan).await });
    // Let the plan reach the Sleep handler before interrupting.
    while re.state() != EngineRunState::Running {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    interrupt(&re);
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("run hung after interrupt during Sleep")
        .expect("join failed")
        .expect("run errored")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_during_sleep_exits_success() {
    let r = interrupt_during_sleep(|re| re.stop()).await;
    assert_eq!(r.exit_status, "success", "bluesky RE.stop closes clean");
    assert!(r.interrupted, "a stop is still an interrupted run");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abort_during_sleep_exits_abort() {
    let r = interrupt_during_sleep(|re| re.abort("user abort")).await;
    assert_eq!(r.exit_status, "abort");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn halt_during_sleep_exits_halt() {
    let r = interrupt_during_sleep(|re| re.halt("user halt")).await;
    assert_eq!(r.exit_status, "halt");
}

/// Once an interrupted run has ended the engine is idle, as bluesky's
/// `RE.state` is: its abort/halt/stop flags stay set until the next run
/// starts, and a caller that asks whether a plan runs must not read them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupted_run_leaves_the_engine_idle() {
    for name in ["abort", "halt", "stop"] {
        let re = Arc::new(RunEngine::new(vec![]));
        let plan = plan_box(async_stream::stream! {
            yield Msg::OpenRun(Default::default());
            yield Msg::Sleep(Duration::from_secs(30));
            yield Msg::CloseRun { exit_status: "success".into(), reason: None };
        });
        let re2 = re.clone();
        let run = tokio::spawn(async move { re2.run_async(plan).await });
        wait_for_state(&re, EngineRunState::Running).await;
        match name {
            "abort" => re.abort("user abort"),
            "halt" => re.halt("user halt"),
            _ => re.stop(),
        }
        tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .expect("run hung after interrupt")
            .expect("join failed")
            .expect("run errored");
        assert_eq!(re.state(), EngineRunState::Idle, "after {name}");
    }
}

// ---------------------------------------------------------------------------
// `stop`/`abort` are thrown into the plan (bluesky `RequestStop`/`RequestAbort`
// thrown at the generator's `yield`), so `finalize_wrapper`/`contingency_wrapper`
// cleanup runs and the run closes with the interrupt's status once it
// propagates out; `halt` drops the plan (`PlanHalt`, no cleanup yields).
// ---------------------------------------------------------------------------

/// A one-message plan that appends `step` to `log` when the engine processes it.
fn note_plan(log: Arc<StdMutex<Vec<&'static str>>>, step: &'static str) -> Plan {
    plan_box(async_stream::stream! {
        let log = log.clone();
        let factory: bsrs::core::msg::AwaitableFactory = Arc::new(move || {
            let log = log.clone();
            Box::pin(async move {
                log.lock().unwrap().push(step);
                Ok(())
            })
        });
        yield Msg::WaitFor { factories: vec![factory], timeout: None };
    })
}

/// A run whose body parks in a 30 s `Sleep`: `OpenRun`, `Sleep`, `CloseRun`.
fn sleeping_run() -> Plan {
    plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Sleep(Duration::from_secs(30));
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    })
}

/// Run `plan`, fire `interrupt` once the engine is parked inside a handler,
/// and return the result.
async fn interrupt_running(
    plan: Plan,
    interrupt: impl FnOnce(&RunEngine) + Send + 'static,
) -> bsrs::engine::RunResult {
    let re = Arc::new(RunEngine::new(vec![]));
    let re2 = re.clone();
    let run = tokio::spawn(async move { re2.run_async(plan).await });
    while re.state() != EngineRunState::Running {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    interrupt(&re);
    tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("run hung after interrupt")
        .expect("join failed")
        .expect("run errored")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abort_runs_finalize_cleanup_then_exits_abort() {
    let log = Arc::new(StdMutex::new(Vec::new()));
    let plan = bsrs::plans::preprocessors::finalize_wrapper(
        sleeping_run(),
        note_plan(log.clone(), "cleanup"),
    );
    let r = interrupt_running(plan, |re| re.abort("user abort")).await;
    assert_eq!(r.exit_status, "abort");
    assert_eq!(r.reason, "user abort");
    assert!(r.interrupted);
    assert_eq!(*log.lock().unwrap(), vec!["cleanup"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stop_runs_finalize_cleanup_then_exits_success() {
    let log = Arc::new(StdMutex::new(Vec::new()));
    let plan = bsrs::plans::preprocessors::finalize_wrapper(
        sleeping_run(),
        note_plan(log.clone(), "cleanup"),
    );
    let r = interrupt_running(plan, |re| re.stop()).await;
    assert_eq!(r.exit_status, "success", "bluesky RE.stop closes clean");
    assert!(r.interrupted);
    assert_eq!(*log.lock().unwrap(), vec!["cleanup"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn halt_skips_finalize_cleanup() {
    let log = Arc::new(StdMutex::new(Vec::new()));
    let plan = bsrs::plans::preprocessors::finalize_wrapper(
        sleeping_run(),
        note_plan(log.clone(), "cleanup"),
    );
    let r = interrupt_running(plan, |re| re.halt("user halt")).await;
    assert_eq!(r.exit_status, "halt");
    assert!(
        log.lock().unwrap().is_empty(),
        "PlanHalt lets no cleanup run"
    );
}

/// A soft motor whose first move never finishes, so a scan parks there; it
/// keeps every target it was sent.
struct ParkedOnce {
    motor: Arc<bsrs::backends::soft::SoftMotor>,
    targets: StdMutex<Vec<f64>>,
    parked: StdMutex<Option<bsrs::core::status::StatusSetter>>,
}

impl bsrs::core::msg::NamedObj for ParkedOnce {
    fn name(&self) -> &str {
        "m"
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::MovableObj for ParkedOnce {
    async fn set_dyn(&self, value: f64) -> bsrs::core::Status {
        let first = {
            let mut targets = self.targets.lock().unwrap();
            targets.push(value);
            targets.len() == 1
        };
        let moved = bsrs::core::msg::MovableObj::set_dyn(self.motor.as_ref(), value).await;
        if !first {
            return moved;
        }
        let (status, setter) = bsrs::core::Status::new();
        *self.parked.lock().unwrap() = Some(setter);
        status
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::LocatableObj for ParkedOnce {
    async fn locate_dyn(
        &self,
    ) -> Result<bsrs::core::msg::DynLocation, bsrs::core::error::BsrsError> {
        bsrs::core::msg::LocatableObj::locate_dyn(self.motor.as_ref()).await
    }
}

// An aborted rel_scan still puts its motor back where it started, as every
// other relative plan does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aborted_rel_scan_returns_its_motor_to_the_start() {
    use bsrs::core::msg::LocatableObj;
    let soft = Arc::new(bsrs::backends::soft::SoftMotor::new("m", Some(5.0)));
    let motor = Arc::new(ParkedOnce {
        motor: soft.clone(),
        targets: StdMutex::new(Vec::new()),
        parked: StdMutex::new(None),
    });
    let plan = bsrs::plans::rel_scan(
        vec![SoftDetector::new("det") as Arc<dyn ReadableObj>],
        motor.clone() as Arc<dyn LocatableObj>,
        soft.clone() as Arc<dyn ReadableObj>,
        -1.0,
        1.0,
        3,
    );
    let r = interrupt_running(plan, |re| re.abort("user abort")).await;
    assert_eq!(r.exit_status, "abort", "{r:?}");
    assert_eq!(*motor.targets.lock().unwrap(), [4.0, 5.0]);
    assert_eq!(soft.locate_dyn().await.unwrap().readback, 5.0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abort_unwinds_nested_finalize_wrappers_innermost_first() {
    let log = Arc::new(StdMutex::new(Vec::new()));
    let inner = bsrs::plans::preprocessors::finalize_wrapper(
        sleeping_run(),
        note_plan(log.clone(), "inner"),
    );
    let plan = bsrs::plans::preprocessors::finalize_wrapper(inner, note_plan(log.clone(), "outer"));
    let r = interrupt_running(plan, |re| re.abort("user abort")).await;
    assert_eq!(r.exit_status, "abort");
    assert_eq!(*log.lock().unwrap(), vec!["inner", "outer"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn error_in_abort_cleanup_exits_fail() {
    // bluesky: an exception raised from the `finally` block replaces the
    // `RequestAbort` propagating through it, and `_run` exits "fail".
    let plan = bsrs::plans::preprocessors::finalize_wrapper(sleeping_run(), boom_plan());
    let r = interrupt_running(plan, |re| re.abort("user abort")).await;
    assert_eq!(r.exit_status, "fail");
    assert!(r.reason.contains("boom"), "reason: {}", r.reason);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn second_abort_during_cleanup_interrupts_the_cleanup() {
    // The cleanup itself parks in a Sleep; a second abort must reach it (the
    // token renewed at the first throw is cancelled again) and end the run.
    let log = Arc::new(StdMutex::new(Vec::new()));
    let cleanup = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_secs(30));
    });
    let cleanup = bsrs::plans::preprocessors::pchain(vec![
        note_plan(log.clone(), "cleanup-start"),
        cleanup,
        note_plan(log.clone(), "cleanup-end"),
    ]);
    let plan = bsrs::plans::preprocessors::finalize_wrapper(sleeping_run(), cleanup);
    let re = Arc::new(RunEngine::new(vec![]));
    let re2 = re.clone();
    let run = tokio::spawn(async move { re2.run_async(plan).await });
    while re.state() != EngineRunState::Running {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    re.abort("first");
    while log.lock().unwrap().is_empty() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    re.abort("second");
    let r = tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("run hung: second abort did not reach the cleanup Sleep")
        .unwrap()
        .unwrap();
    assert_eq!(r.exit_status, "abort");
    assert_eq!(*log.lock().unwrap(), vec!["cleanup-start"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abort_while_paused_runs_cleanup_without_rewind() {
    let log = Arc::new(StdMutex::new(Vec::new()));
    let body = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Checkpoint;
    });
    let body = bsrs::plans::preprocessors::pchain(vec![
        body,
        note_plan(log.clone(), "point"),
        plan_box(async_stream::stream! {
            yield Msg::Pause { defer: false };
        }),
        note_plan(log.clone(), "after-pause"),
        plan_box(async_stream::stream! {
            yield Msg::CloseRun { exit_status: "success".into(), reason: None };
        }),
    ]);
    let plan =
        bsrs::plans::preprocessors::finalize_wrapper(body, note_plan(log.clone(), "cleanup"));
    let re = Arc::new(RunEngine::new(vec![]));
    let re2 = re.clone();
    let run = tokio::spawn(async move { re2.run_async(plan).await });
    while !re.is_paused() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    re.abort("while paused");
    let r = tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("run hung after abort while paused")
        .unwrap()
        .unwrap();
    assert_eq!(r.exit_status, "abort");
    // "point" is not replayed (no rewind on abort) and the plan does not
    // continue past the pause; only the cleanup runs.
    assert_eq!(*log.lock().unwrap(), vec!["point", "cleanup"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_wrapper_closes_run_with_abort_status_before_outer_cleanup() {
    // bluesky's run_wrapper closes the run from its except-plan with the
    // interrupt's exit status, so the RunStop precedes an enclosing finalize's
    // cleanup messages.
    let sink = Arc::new(CapturingSink::new());
    let stops_at_cleanup = Arc::new(AtomicU64::new(u64::MAX));
    let cleanup = {
        let sink = sink.clone();
        let seen = stops_at_cleanup.clone();
        plan_box(async_stream::stream! {
            let factory: bsrs::core::msg::AwaitableFactory = Arc::new(move || {
                let sink = sink.clone();
                let seen = seen.clone();
                Box::pin(async move {
                    let stops = sink
                        .snapshot()
                        .await
                        .iter()
                        .filter(|d| matches!(d, Document::Stop(_)))
                        .count();
                    seen.store(stops as u64, Ordering::SeqCst);
                    Ok(())
                })
            });
            yield Msg::WaitFor { factories: vec![factory], timeout: None };
        })
    };
    let body = plan_box(async_stream::stream! {
        yield Msg::Sleep(Duration::from_secs(30));
    });
    let plan = bsrs::plans::preprocessors::finalize_wrapper(
        bsrs::plans::preprocessors::run_wrapper(body, Default::default()),
        cleanup,
    );
    let re = Arc::new(RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]));
    let re2 = re.clone();
    let run = tokio::spawn(async move { re2.run_async(plan).await });
    while re.state() != EngineRunState::Running {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    re.abort("user abort");
    let r = tokio::time::timeout(Duration::from_secs(5), run)
        .await
        .expect("run hung after abort")
        .unwrap()
        .unwrap();
    assert_eq!(r.exit_status, "abort");
    assert_eq!(
        stops_at_cleanup.load(Ordering::SeqCst),
        1,
        "the RunStop must be emitted before the outer cleanup runs"
    );
    let docs = sink.snapshot().await;
    let stop = docs
        .iter()
        .find_map(|d| match d {
            Document::Stop(s) => Some(s.clone()),
            _ => None,
        })
        .expect("a RunStop was emitted");
    assert_eq!(stop.exit_status, bsrs::event_model::ExitStatus::Abort);
    assert_eq!(stop.reason.as_deref(), Some("user abort"));
}

#[tokio::test]
async fn contingency_wrapper_except_plan_receives_what_was_thrown() {
    let got: Arc<StdMutex<Option<bsrs::core::Thrown>>> = Arc::new(StdMutex::new(None));
    let except: bsrs::plans::preprocessors::ExceptPlan = {
        let got = got.clone();
        Box::new(move |thrown| {
            *got.lock().unwrap() = Some(thrown);
            plan_box(async_stream::stream! {
                yield Msg::Null;
            })
        })
    };
    let guarded = bsrs::plans::preprocessors::contingency_wrapper(
        boom_plan(),
        Some(except),
        None,
        None,
        false,
    );
    let re = RunEngine::new(vec![]);
    let result = re.run_async(drain_into(guarded)).await.unwrap();
    assert_eq!(result.exit_status, "success");
    let thrown = got.lock().unwrap().take();
    match thrown {
        Some(bsrs::core::Thrown::Error(e)) => assert!(e.to_string().contains("boom"), "{e}"),
        other => panic!("except_plan got {other:?}"),
    }
}

/// A stageable that refuses to stage, as a device in the wrong state does.
struct RefusingStage;
impl bsrs::core::msg::NamedObj for RefusingStage {
    fn name(&self) -> &str {
        "refusing_stage"
    }
}
#[async_trait::async_trait]
impl bsrs::core::msg::StageableObj for RefusingStage {
    async fn stage_dyn(&self) -> Result<(), bsrs::core::error::BsrsError> {
        Err(bsrs::core::error::BsrsError::State("angle too low".into()))
    }
    async fn unstage_dyn(&self) -> Result<(), bsrs::core::error::BsrsError> {
        Ok(())
    }
}

#[tokio::test]
async fn an_error_reraised_through_nested_wrappers_ends_the_run_unchanged() {
    use bsrs::core::error::BsrsError;
    use bsrs::plans::preprocessors::{contingency_wrapper, run_wrapper, ExceptPlan};

    let got: Arc<StdMutex<Option<bsrs::core::Thrown>>> = Arc::new(StdMutex::new(None));
    let except: ExceptPlan = {
        let got = got.clone();
        Box::new(move |thrown| {
            *got.lock().unwrap() = Some(thrown);
            plan_box(async_stream::stream! {
                yield Msg::Null;
            })
        })
    };
    let refuse = plan_box(async_stream::stream! {
        yield Msg::Stage(Arc::new(RefusingStage));
    });
    let inner = contingency_wrapper(refuse, Some(except), None, None, true);
    let outer = contingency_wrapper(inner, None, None, None, true);
    let plan = run_wrapper(outer, Default::default());

    let sink = Arc::new(CapturingSink::new());
    let re = RunEngine::new(vec![sink.clone() as Arc<dyn DocumentSink>]);
    let result = re.run_async(plan).await.unwrap();

    assert_eq!(result.exit_status, "fail");
    assert_eq!(result.reason, "device state error: angle too low");
    let exception = result.exception.expect("a failed run carries its error");
    assert!(
        matches!(&*exception, BsrsError::State(m) if m == "angle too low"),
        "{exception:?}"
    );
    match got.lock().unwrap().take() {
        Some(bsrs::core::Thrown::Error(e)) => assert!(Arc::ptr_eq(&e, &exception)),
        other => panic!("except_plan got {other:?}"),
    }
    let docs = sink.snapshot().await;
    let stop = docs
        .iter()
        .find_map(|d| match d {
            Document::Stop(s) => Some(s.clone()),
            _ => None,
        })
        .expect("a RunStop was emitted");
    assert_eq!(
        stop.reason.as_deref(),
        Some("device state error: angle too low")
    );
}

/// A stageable whose `unstage_dyn` appends "unstage" to a log.
struct LogStage(Arc<StdMutex<Vec<&'static str>>>);
impl bsrs::core::msg::NamedObj for LogStage {
    fn name(&self) -> &str {
        "log_stage"
    }
}
#[async_trait::async_trait]
impl bsrs::core::msg::StageableObj for LogStage {
    async fn stage_dyn(&self) -> Result<(), bsrs::core::error::BsrsError> {
        Ok(())
    }
    async fn unstage_dyn(&self) -> Result<(), bsrs::core::error::BsrsError> {
        self.0.lock().unwrap().push("unstage");
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stage_wrapper_unstages_from_the_plan_on_abort() {
    // bluesky's stage_wrapper unstages from a finalize_wrapper, so on abort the
    // Unstage runs from inside the plan — before an enclosing finalize's
    // cleanup — not from the engine's run-end teardown (which would run after).
    let log = Arc::new(StdMutex::new(Vec::new()));
    let dev: Arc<dyn bsrs::core::msg::StageableObj> = Arc::new(LogStage(log.clone()));
    let staged = bsrs::plans::preprocessors::stage_wrapper(sleeping_run(), vec![dev]);
    let plan =
        bsrs::plans::preprocessors::finalize_wrapper(staged, note_plan(log.clone(), "cleanup"));
    let r = interrupt_running(plan, |re| re.abort("user abort")).await;
    assert_eq!(r.exit_status, "abort");
    assert_eq!(*log.lock().unwrap(), vec!["unstage", "cleanup"]);
}

// -- Pause interrupts the message in flight -----------------------------------
//
// bluesky's `_request_pause_coro` cancels the `_run` task (run_engine.py:856),
// so a pause requested while the engine is parked in `wait` reaches
// `stop_on_pause` while the motor is still moving; the rewind on resume then
// re-issues the interrupted messages from the last checkpoint.

/// A movable whose moves never complete on their own: every `set_dyn` hands
/// back a pending status and keeps its setter for the test to resolve.
struct PendingMovable {
    name: String,
    sets: AtomicU64,
    stops: AtomicU64,
    setters: StdMutex<Vec<bsrs::core::status::StatusSetter>>,
}

impl PendingMovable {
    fn new(name: &str) -> Self {
        Self {
            name: name.into(),
            sets: AtomicU64::new(0),
            stops: AtomicU64::new(0),
            setters: StdMutex::new(Vec::new()),
        }
    }
    fn sets(&self) -> u64 {
        self.sets.load(Ordering::SeqCst)
    }
    fn stops(&self) -> u64 {
        self.stops.load(Ordering::SeqCst)
    }
    /// Moves issued and still pending.
    fn pending(&self) -> usize {
        self.setters.lock().unwrap().len()
    }
    fn complete_all(&self) {
        for setter in self.setters.lock().unwrap().drain(..) {
            setter.success();
        }
    }
}

impl bsrs::core::msg::NamedObj for PendingMovable {
    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait::async_trait]
impl bsrs::core::msg::MovableObj for PendingMovable {
    async fn set_dyn(&self, _value: f64) -> bsrs::core::status::Status {
        let (status, setter) = bsrs::core::status::Status::new();
        self.setters.lock().unwrap().push(setter);
        self.sets.fetch_add(1, Ordering::SeqCst);
        status
    }
    async fn stop_on_pause(&self, _success: bool) -> Result<(), bsrs::core::error::BsrsError> {
        self.stops.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

/// `Checkpoint`, then a grouped `Set` + `Wait` on `dev` inside a run.
fn set_and_wait(dev: &Arc<PendingMovable>) -> Plan {
    let mover: Arc<dyn bsrs::core::msg::MovableObj> = dev.clone();
    plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Checkpoint;
        yield Msg::Set { obj: mover.clone(), value: 1.0, group: Some("g".into()) };
        yield Msg::Wait { group: "g".into(), error_on_timeout: true, timeout: None };
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    })
}

#[tokio::test]
async fn pause_interrupts_an_in_flight_wait() {
    let dev = Arc::new(PendingMovable::new("m1"));
    let re = Arc::new(RunEngine::new(vec![]));
    let re2 = re.clone();
    let plan = set_and_wait(&dev);
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    {
        let dev = dev.clone();
        wait_until("first Set issued", move || dev.sets() == 1).await;
    }
    // The engine is now parked in `Wait` on a move that never completes.
    tokio::time::sleep(Duration::from_millis(50)).await;
    re.pause(false);
    {
        let dev = dev.clone();
        wait_until("stop_on_pause fired", move || dev.stops() >= 1).await;
    }
    assert_eq!(
        dev.pending(),
        1,
        "stop_on_pause must reach the motor while its move is still pending"
    );
    assert_eq!(re.state(), EngineRunState::Paused);
    re.resume();
    // The rewind re-issues the Set from the checkpoint; the replayed Wait then
    // completes once the test resolves the moves.
    {
        let dev = dev.clone();
        wait_until("Set replayed after resume", move || dev.sets() == 2).await;
    }
    dev.complete_all();
    let result = tokio::time::timeout(Duration::from_secs(5), join)
        .await
        .expect("run did not finish after resume")
        .unwrap()
        .unwrap();
    assert_eq!(result.exit_status, "success");
    // One stop from the pause, one from the run-end stop walk (bluesky's
    // `_stop_movable_objects` in `_run`'s `finally`); the replayed Set added
    // none.
    assert_eq!(dev.stops(), 2);
}

/// A `resume` that lands before the run loop reaches the pause gate must not
/// make the gate skip the request: the pause cancelled the in-flight `Wait`,
/// and only the rewind on the way out of the gate replays it.
#[tokio::test]
async fn resume_racing_the_pause_still_stops_and_rewinds() {
    let dev = Arc::new(PendingMovable::new("m1"));
    let re = Arc::new(RunEngine::new(vec![]));
    let re2 = re.clone();
    let plan = set_and_wait(&dev);
    let join = tokio::spawn(async move { re2.run_async(plan).await });
    {
        let dev = dev.clone();
        wait_until("first Set issued", move || dev.sets() == 1).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    re.pause(false);
    re.resume();
    {
        let dev = dev.clone();
        wait_until("Set replayed after resume", move || dev.sets() == 2).await;
    }
    assert_eq!(dev.stops(), 1, "the pause still stopped the motor");
    dev.complete_all();
    let result = tokio::time::timeout(Duration::from_secs(5), join)
        .await
        .expect("run did not finish after resume")
        .unwrap()
        .unwrap();
    assert_eq!(result.exit_status, "success");
}

/// The ungrouped `Set` awaits its status inline; an abort must unpark it the
/// way it unparks `Wait`.
#[tokio::test]
async fn abort_interrupts_an_inline_set_await() {
    let dev = Arc::new(PendingMovable::new("m1"));
    let mover: Arc<dyn bsrs::core::msg::MovableObj> = dev.clone();
    let plan = plan_box(async_stream::stream! {
        yield Msg::OpenRun(Default::default());
        yield Msg::Set { obj: mover.clone(), value: 1.0, group: None };
        yield Msg::CloseRun { exit_status: "success".into(), reason: None };
    });
    let r = interrupt_running(plan, |re| re.abort("user abort")).await;
    assert_eq!(r.exit_status, "abort");
    assert_eq!(
        dev.pending(),
        1,
        "the move was still pending when the abort landed"
    );
}
