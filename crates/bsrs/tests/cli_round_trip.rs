//! End-to-end test: spawn `bsrs qs-manager`, drive it via
//! `bsrs qs ...` subcommands, and verify the responses.
//!
//! The test binds to an IPC socket (no TCP port collisions) under
//! `/tmp/bsrs-cli-it-<pid>-<seq>.sock`.
//!
//! Gated on the `cli` feature: the test drives the `bsrs` binary, which
//! is only built (and `CARGO_BIN_EXE_bsrs` only set) when `cli` is on.

#![cfg(feature = "cli")]

use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::sleep;
use std::time::{Duration, Instant};

fn rand_id() -> u64 {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let n = SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    nanos.wrapping_add(n.wrapping_mul(0x9E37_79B9_7F4A_7C15))
}

fn bsrs_bin() -> std::path::PathBuf {
    // Compile-time lookup: cargo guarantees the var while *building* an
    // integration test, but not in the test process's runtime env
    // (cargo 1.92 no longer exports it there).
    std::path::PathBuf::from(env!("CARGO_BIN_EXE_bsrs"))
}

/// A directory `/tmp/bsrs-cli-it-XXXXXX` for the files the harness makes for
/// its daemons: sockets, checkpoint journals, default `RE.md` files. It goes,
/// whole, with the last daemon holding it, a panicking test's included.
fn scratch_dir() -> Arc<tempfile::TempDir> {
    Arc::new(
        tempfile::Builder::new()
            .prefix("bsrs-cli-it-")
            .tempdir_in("/tmp")
            .expect("scratch dir"),
    )
}

struct Manager {
    child: Child,
    control: String,
    checkpoints: String,
    /// Its default `RE.md` file; `None` when the test named one with
    /// `--metadata`.
    metadata: Option<PathBuf>,
    /// Holds every file above; dropped after the daemon is killed.
    dir: Arc<tempfile::TempDir>,
}

impl Drop for Manager {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_manager() -> Manager {
    spawn_manager_with(&[], &[])
}

fn spawn_manager_with(extra_args: &[&str], envs: &[(&str, &str)]) -> Manager {
    spawn_manager_md(None, extra_args, envs)
}

/// A manager keeping `RE.md` in `metadata`, which outlives it, or by default
/// beside its own checkpoint journal, which goes with it.
fn spawn_manager_md(metadata: Option<&str>, extra_args: &[&str], envs: &[(&str, &str)]) -> Manager {
    spawn_manager_in(&scratch_dir(), metadata, extra_args, envs)
}

/// A manager whose sockets and journal go in `dir`, beside those of any
/// other manager there.
fn spawn_manager_in(
    dir: &Arc<tempfile::TempDir>,
    metadata: Option<&str>,
    extra_args: &[&str],
    envs: &[(&str, &str)],
) -> Manager {
    let id = rand_id();
    let file = |name: &str| dir.path().join(format!("{id}-{name}"));
    let control = format!("ipc://{}", file("c.sock").display());
    let documents = format!("ipc://{}", file("d.sock").display());
    // Isolate the checkpoint journal: without --checkpoints the daemon
    // reads/writes the user-global ~/.bsrs/checkpoints.jsonl, so tests
    // would both pollute real operator state and inherit its size.
    let checkpoints = file("ckpt.jsonl").display().to_string();
    let child = Command::new(bsrs_bin())
        .args([
            "qs-manager",
            "--control",
            &control,
            "--documents",
            &documents,
            "--checkpoints",
            &checkpoints,
            "--soft-detectors",
            "1",
            "--soft-motors",
            "1",
        ])
        .args(metadata.map(|md| ["--metadata", md]).into_iter().flatten())
        .args(extra_args)
        .envs(envs.iter().copied())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn bsrs qs-manager");
    let manager = Manager {
        metadata: metadata
            .is_none()
            .then(|| bsrs::engine::md_file::default_path(checkpoints.as_ref(), &control)),
        child,
        control,
        checkpoints,
        dir: dir.clone(),
    };
    // Wait until the control socket file appears (server is listening).
    let socket = file("c.sock");
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if socket.exists() {
            sleep(Duration::from_millis(50));
            return manager;
        }
        sleep(Duration::from_millis(20));
    }
    panic!("manager did not bind {} within 3s", manager.control);
}

// Every file the harness made for a daemon, both sockets included, goes
// with it, when a test ends and when it panics.
#[test]
fn a_dropped_manager_leaves_no_files() {
    let made = |m: &Manager| {
        let dir = m.dir.path().to_path_buf();
        for end in [&m.control, &m.checkpoints] {
            assert!(end
                .trim_start_matches("ipc://")
                .starts_with(dir.to_str().unwrap()));
        }
        let names: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        for end in ["-c.sock", "-d.sock"] {
            assert!(names.iter().any(|n| n.ends_with(end)), "{names:?}");
        }
        dir
    };
    let m = spawn_manager();
    let dir = made(&m);
    drop(m);
    assert!(!dir.exists(), "{} outlived its manager", dir.display());

    let seen = std::sync::Mutex::new(None);
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let m = spawn_manager();
        *seen.lock().unwrap() = Some(made(&m));
        panic!("a test failing with its manager up");
    }));
    assert!(panicked.is_err());
    let dir = seen.into_inner().unwrap().expect("the manager started");
    assert!(!dir.exists(), "{} outlived a panic", dir.display());
}

fn run_client(addr: &str, args: &[&str]) -> (String, String, i32) {
    run_client_env(addr, args, &[], "")
}

/// Run `bsrs qs` with `envs` added (and no inherited `BSRS_QS_API_KEY`)
/// and `input` on stdin.
#[allow(clippy::zombie_processes)]
fn run_client_env(
    addr: &str,
    args: &[&str],
    envs: &[(&str, &str)],
    input: &str,
) -> (String, String, i32) {
    // We DO call `child.wait()` at the end of this function. The
    // zombie_processes lint trips because of the spawn-then-take-pipes
    // dance, not because we leak the handle.
    let mut child = Command::new(bsrs_bin())
        .arg("qs")
        .arg("--address")
        .arg(addr)
        .args(args)
        .env_remove("BSRS_QS_API_KEY")
        .envs(envs.iter().copied())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn bsrs qs");
    if let Some(mut i) = child.stdin.take() {
        i.write_all(input.as_bytes()).expect("write client stdin");
    }
    let mut stdout = String::new();
    let mut stderr = String::new();
    if let Some(mut o) = child.stdout.take() {
        o.read_to_string(&mut stdout).ok();
    }
    if let Some(mut e) = child.stderr.take() {
        e.read_to_string(&mut stderr).ok();
    }
    let status = child.wait().expect("wait client");
    (stdout, stderr, status.code().unwrap_or(-1))
}

#[test]
fn ping_returns_status_dict() {
    let m = spawn_manager();
    let (out, err, code) = run_client(&m.control, &["ping"]);
    assert_eq!(code, 0, "stderr: {err}");
    // ping returns the full status dict (same as status, ref manager.py:1888).
    assert!(
        out.contains("manager_state"),
        "ping should return status dict: {out}"
    );
}

// The client speaks CURVE exactly when it holds the server's public key:
// with it the round trip succeeds, without it the CURVE server never
// answers.
#[test]
fn client_uses_curve_when_given_the_server_public_key() {
    let (server_pub, server_priv) = bsrs::qs::generate_zmq_keys().unwrap();
    let m = spawn_manager_with(&[], &[("QSERVER_ZMQ_PRIVATE_KEY", &server_priv)]);
    let (out, err, code) = run_client_env(
        &m.control,
        &["--timeout-ms", "3000", "ping"],
        &[("QSERVER_ZMQ_PUBLIC_KEY", &server_pub)],
        "",
    );
    assert_eq!(code, 0, "stderr: {err}");
    assert!(out.contains("manager_state"), "CURVE ping: {out}");

    let (out, _, code) = run_client_env(
        &m.control,
        &["--timeout-ms", "500", "ping"],
        &[("QSERVER_ZMQ_PUBLIC_KEY", "")],
        "",
    );
    assert_ne!(code, 0, "plaintext client reached a CURVE server: {out}");
}

// The default group is read-only and `lua_eval` admin-class, so an
// evaluation that returns proves the key reached the server.
const STAFF_KEY_PERMISSIONS: &str = r#"
    default_group = "viewer"
    [user_groups.viewer]
    read_only = true
    [user_groups.staff]
    admin = true
    allowed_plans = [".*"]
    allowed_devices = [".*"]
    [api_keys]
    "staff-key" = "staff"
"#;

// The client takes the key from BSRS_QS_API_KEY or `--api-key`, the flag
// winning; with neither the caller is the read-only default group.
#[test]
fn client_sends_the_api_key_from_env_or_flag() {
    let dir = tempfile::tempdir().unwrap();
    let perms = dir.path().join("permissions.toml");
    std::fs::write(&perms, STAFF_KEY_PERMISSIONS).unwrap();
    let m = spawn_manager_with(&["--permissions", perms.to_str().unwrap()], &[]);
    // The repl keeps a history file under $HOME.
    let home = dir.path().to_str().unwrap();
    // The repl opens the environment first, with the same key.
    let repl = ["repl"];
    let line = "return 40 + 2\n";

    let (out, err, _) = run_client_env(
        &m.control,
        &repl,
        &[("HOME", home), ("BSRS_QS_API_KEY", "staff-key")],
        line,
    );
    assert!(out.contains("=> 42"), "env key: {out} / {err}");

    let (out, err, _) = run_client_env(&m.control, &repl, &[("HOME", home)], line);
    assert!(!out.contains("=> 42"), "no key must be refused: {out}");
    assert!(err.contains("RBAC"), "{err}");

    let (out, err, _) = run_client_env(
        &m.control,
        &["repl", "--api-key", "staff-key"],
        &[("HOME", home), ("BSRS_QS_API_KEY", "not-a-key")],
        line,
    );
    assert!(out.contains("=> 42"), "flag over env: {out} / {err}");

    // Every other subcommand reads the variable too.
    let (_, err, code) = run_client_env(
        &m.control,
        &["queue", "clear"],
        &[("BSRS_QS_API_KEY", "staff-key")],
        "",
    );
    assert_eq!(code, 0, "{err}");
    let (_, err, code) = run_client_env(&m.control, &["queue", "clear"], &[], "");
    assert_ne!(code, 0, "read-only default group cleared the queue");
    assert!(err.contains("RBAC"), "{err}");
}

#[test]
fn allowed_lists_count_and_devices() {
    let m = spawn_manager();
    let (out, _err, code) = run_client(&m.control, &["allowed", "plans"]);
    assert_eq!(code, 0);
    assert!(out.contains("\"count\""), "expected count plan in {out}");

    let (out, _err, code) = run_client(&m.control, &["allowed", "devices"]);
    assert_eq!(code, 0);
    assert!(out.contains("\"det1\""), "expected det1 in {out}");
    assert!(out.contains("\"m1\""), "expected m1 in {out}");
}

#[test]
fn full_count_e2e_through_cli() {
    let m = spawn_manager();
    let addr = m.control.clone();

    let (_, _, c) = run_client(&addr, &["environment", "open"]);
    assert_eq!(c, 0);

    let (out, _err, c) = run_client(&addr, &["queue", "add", "count", "det1", "3"]);
    assert_eq!(c, 0);
    assert!(out.contains("\"item_uid\""));

    let (_, _, c) = run_client(&addr, &["queue", "start"]);
    assert_eq!(c, 0);

    // Poll status until idle + plans_run >= 1.
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut done = false;
    while Instant::now() < deadline {
        let (out, _err, c) = run_client(&addr, &["status"]);
        assert_eq!(c, 0);
        if out.contains("\"plans_run\": 1") && out.contains("\"manager_state\": \"idle\"") {
            done = true;
            break;
        }
        sleep(Duration::from_millis(100));
    }
    assert!(done, "queue did not finish via CLI");
}

/// Opens the environment of a manager just started.
fn open_environment(m: &Manager) {
    let (_, _, c) = run_client(&m.control, &["environment", "open"]);
    assert_eq!(c, 0);
}

/// Runs one `count` from the queue and reads back RE.md's scan_id.
fn count_once(control: &str) -> serde_json::Value {
    let (_, _, c) = run_client(control, &["queue", "add", "count", "det1", "1"]);
    assert_eq!(c, 0);
    let (status, _, _) = run_client(control, &["status"]);
    let status: serde_json::Value = serde_json::from_str(&status).unwrap();
    let before = status["plans_run"].as_u64().unwrap();
    let (_, _, c) = run_client(control, &["queue", "start"]);
    assert_eq!(c, 0);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let (out, _, _) = run_client(control, &["status"]);
        let status: serde_json::Value = serde_json::from_str(&out).unwrap();
        if status["plans_run"].as_u64() == Some(before + 1) && status["manager_state"] == "idle" {
            break;
        }
        assert!(Instant::now() < deadline, "the run did not finish: {out}");
        sleep(Duration::from_millis(100));
    }
    let (out, _, c) = run_client(control, &["re", "metadata"]);
    assert_eq!(c, 0);
    let reply: serde_json::Value = serde_json::from_str(&out).unwrap();
    reply["re_metadata"]["scan_id"].clone()
}

/// The practice daemon serves `scan` and `rel_scan` from the queue, the motor
/// typed `Movable`, and each item over the soft motor makes one run.
#[test]
fn a_practice_manager_runs_scan_and_rel_scan_items() {
    let m = spawn_manager();
    let rpc = |method: &str, params: serde_json::Value| -> serde_json::Value {
        let (out, err, _) = run_client(&m.control, &["raw", method, &params.to_string()]);
        serde_json::from_str(&out).unwrap_or_else(|_| panic!("{method}: {out}{err}"))
    };
    open_environment(&m);
    let plans = rpc("plans_allowed", serde_json::json!({}));
    for plan in ["scan", "rel_scan"] {
        assert_eq!(
            plans["plans_allowed"][plan]["parameters"][1]["annotation"]["type"], "Movable",
            "{plans}"
        );
    }
    let kwargs = serde_json::json!(
        {"detectors": ["det1"], "motor": "m1", "start": -1, "stop": 1, "num": 3}
    );
    for (n, plan) in ["scan", "rel_scan"].into_iter().enumerate() {
        let item =
            serde_json::json!({"item": {"item_type": "plan", "name": plan, "kwargs": kwargs}});
        let r = rpc("queue_item_execute", item);
        assert_eq!(r["success"], true, "{plan}: {r}");
        let deadline = Instant::now() + Duration::from_secs(5);
        let item = loop {
            let history = rpc("history_get", serde_json::json!({}));
            if let Some(item) = history["items"].get(n) {
                break item.clone();
            }
            assert!(Instant::now() < deadline, "{plan}: {history}");
            sleep(Duration::from_millis(100));
        };
        assert_eq!(item["name"], plan, "{item}");
        assert_eq!(item["result"]["exit_status"], "success", "{item}");
        assert_eq!(
            item["result"]["run_uids"].as_array().map(Vec::len),
            Some(1),
            "{item}"
        );
    }
}

/// A restarted daemon numbers its next run after its last one: RE.md, the
/// scan_id in it included, comes back from `--metadata`.
#[test]
fn a_restarted_manager_numbers_its_run_after_the_last() {
    let dir = tempfile::tempdir().unwrap();
    let md = dir.path().join("metadata.json");
    for expected in [1, 2] {
        let m = spawn_manager_md(Some(md.to_str().unwrap()), &[], &[]);
        open_environment(&m);
        assert_eq!(count_once(&m.control), expected);
        drop(m); // the daemon is killed; the next pass starts a new one
    }
}

/// Two daemons on one host, journals in one directory and neither told
/// where RE.md lives, keep apart files: one's runs leave the other's
/// scan_id alone.
#[test]
fn two_managers_on_one_host_keep_their_own_scan_id() {
    let dir = scratch_dir();
    let engine = spawn_manager_in(&dir, None, &[], &[]);
    let practice = spawn_manager_in(&dir, None, &[], &[]);
    open_environment(&engine);
    assert_eq!(count_once(&engine.control), 1);
    assert_eq!(count_once(&engine.control), 2);
    // Opened after the engine's runs, so a shared file would hand it 2.
    open_environment(&practice);
    assert_eq!(count_once(&practice.control), 1);
    for m in [&engine, &practice] {
        let file = m.metadata.as_ref().unwrap();
        assert!(file.exists(), "{} was not written", file.display());
    }
}

#[test]
fn unknown_method_returns_nonzero_exit() {
    let m = spawn_manager();
    // Using a known-but-no-args method incorrectly is enough; force it
    // by sending a typo via env. Here we run a valid method when no
    // environment is open: queue_start should fail with a server error.
    let (_, err, code) = run_client(&m.control, &["queue", "start"]);
    assert_ne!(code, 0, "queue start without env should exit non-zero");
    assert!(err.contains("server error") || err.contains("environment"));
}

#[test]
fn lua_eval_inspect_runs_against_running_daemon() {
    // Drives the lua_eval pipeline end-to-end through the bsrs
    // binary: spawn manager (which wires ManagerLuaState), open env,
    // submit a lua_eval that inspects the soft motor, poll
    // task_status until completed, fetch task_result.
    let m = spawn_manager();
    // open env
    let (_, _, c) = run_client(&m.control, &["environment", "open"]);
    assert_eq!(c, 0);

    // submit lua_eval
    let (out, _err, code) = run_client(
        &m.control,
        &["raw", "lua_eval", r#"{"source":"m1:inspect().readback"}"#],
    );
    assert_eq!(code, 0);
    let task_uid = out
        .lines()
        .find_map(|l| {
            l.trim()
                .strip_prefix(r#""task_uid": ""#)
                .and_then(|s| s.strip_suffix(r#"""#))
                .or_else(|| l.trim().strip_prefix(r#""task_uid": ""#))
        })
        .map(str::to_string)
        .unwrap_or_else(|| panic!("no task_uid in: {out}"));

    // poll task_result up to 3s
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut final_result: Option<String> = None;
    while Instant::now() < deadline {
        sleep(Duration::from_millis(80));
        let params = format!(r#"{{"task_uid":"{task_uid}"}}"#);
        let (out2, _, c2) = run_client(&m.control, &["raw", "task_result", &params]);
        assert_eq!(c2, 0);
        if out2.contains(r#""status": "completed""#) {
            final_result = Some(out2);
            break;
        }
    }
    let r = final_result.expect("task did not complete within 3s");
    assert!(
        r.contains(r#""success": true"#),
        "expected success, got {r}"
    );
    assert!(
        r.contains(r#""return_value": "0""#),
        "expected return_value=0 (m1 starts at 0.0), got {r}"
    );
}

#[test]
fn daemon_soft_motor_is_locatable() {
    // `--soft-motors` registered the motor as readable + movable only,
    // so the daemon could move `m1` but `m1:locate()` reported it "is
    // not locatable" — the device was half-visible with nothing at the
    // registration site saying so.
    let m = spawn_manager();
    let (_, _, c) = run_client(&m.control, &["environment", "open"]);
    assert_eq!(c, 0);

    let (out, _err, code) = run_client(
        &m.control,
        &["raw", "lua_eval", r#"{"source":"m1:locate().readback"}"#],
    );
    assert_eq!(code, 0);
    let task_uid = out
        .lines()
        .find_map(|l| {
            l.trim()
                .strip_prefix(r#""task_uid": ""#)
                .and_then(|s| s.strip_suffix(r#"""#))
        })
        .map(str::to_string)
        .unwrap_or_else(|| panic!("no task_uid in: {out}"));

    let deadline = Instant::now() + Duration::from_secs(3);
    let mut final_result: Option<String> = None;
    while Instant::now() < deadline {
        sleep(Duration::from_millis(80));
        let params = format!(r#"{{"task_uid":"{task_uid}"}}"#);
        let (out2, _, c2) = run_client(&m.control, &["raw", "task_result", &params]);
        assert_eq!(c2, 0);
        if out2.contains(r#""status": "completed""#) {
            final_result = Some(out2);
            break;
        }
    }
    let r = final_result.expect("task did not complete within 3s");
    assert!(
        r.contains(r#""success": true"#),
        "m1:locate() must work on a daemon-registered soft motor, got {r}"
    );
    assert!(
        r.contains(r#""return_value": "0""#),
        "expected readback=0 (m1 starts at 0.0), got {r}"
    );
}

#[test]
fn lua_eval_runs_count_plan_through_daemon() {
    // The killer feature: run a count plan from inside the daemon's
    // shared mlua state via lua_eval. End-to-end across REQ/REP +
    // tokio task spawn + bsrs_runtime block_on inside Lua.
    let m = spawn_manager();
    let (_, _, c) = run_client(&m.control, &["environment", "open"]);
    assert_eq!(c, 0);

    let (out, _err, code) = run_client(
        &m.control,
        &[
            "raw",
            "lua_eval",
            r#"{"source":"RE:run(count({det1}, 3))"}"#,
        ],
    );
    assert_eq!(code, 0);
    let task_uid = out
        .lines()
        .find_map(|l| {
            l.trim()
                .strip_prefix(r#""task_uid": ""#)
                .and_then(|s| s.strip_suffix(r#"""#))
        })
        .map(str::to_string)
        .unwrap_or_else(|| panic!("no task_uid in: {out}"));

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut got_completed = false;
    while Instant::now() < deadline {
        sleep(Duration::from_millis(100));
        let params = format!(r#"{{"task_uid":"{task_uid}"}}"#);
        let (out2, _, c2) = run_client(&m.control, &["raw", "task_result", &params]);
        assert_eq!(c2, 0);
        if out2.contains(r#""status": "completed""#) {
            got_completed = true;
            assert!(
                out2.contains("exit_status=success"),
                "expected exit_status=success, got {out2}"
            );
            break;
        }
    }
    assert!(got_completed, "RE:run(count) did not complete in 5s");
}

#[test]
fn re_abort_cancels_in_flight_lua_eval_plan() {
    // R5.2: a long-running plan started via lua_eval (RE:run inside
    // Lua) must be cancellable via the standard re_abort RPC. The
    // qs-server's REP loop is free during lua_eval (returns task_uid
    // immediately), so a parallel re_abort reaches dispatch and the
    // engine's abort flag propagates through bsrs_runtime's
    // block_on inside Lua.
    //
    // This guards against future regressions where lua_eval might
    // accidentally hold the REP loop or where the engine no longer
    // honors abort from outside the queue worker.
    let m = spawn_manager();
    let (_, _, c) = run_client(&m.control, &["environment", "open"]);
    assert_eq!(c, 0);

    // 5-second plan via Lua coroutine: 10 sleeps of 500 ms each.
    let lua = r#"
local function long_sleeper(n, secs)
    for i = 1, n do
        coroutine.yield(msg.sleep(secs))
    end
end
return tostring(RE:run(plan(long_sleeper, 10, 0.5)))
"#;
    let params = format!(r#"{{"source":{}}}"#, serde_json::json!(lua));
    let (out, _err, code) = run_client(&m.control, &["raw", "lua_eval", &params]);
    assert_eq!(code, 0);
    let task_uid = out
        .lines()
        .find_map(|l| {
            l.trim()
                .strip_prefix(r#""task_uid": ""#)
                .and_then(|s| s.strip_suffix(r#"""#))
        })
        .map(str::to_string)
        .unwrap_or_else(|| panic!("no task_uid in: {out}"));

    // Wait briefly so the plan starts, then abort.
    sleep(Duration::from_millis(400));
    let (_, _, c) = run_client(&m.control, &["re", "abort"]);
    assert_eq!(c, 0, "re abort RPC should succeed while plan is in-flight");

    // Plan should resolve well before the 5-second nominal duration.
    // The engine surfaces aborted runs with `exit_status=fail` or
    // `exit_status=abort` (depending on whether OpenRun completed
    // before the abort fired); we assert the abort cut the run short
    // by requiring completion within 3 s and exit_status != success.
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut got_completed = false;
    while Instant::now() < deadline {
        sleep(Duration::from_millis(100));
        let p = format!(r#"{{"task_uid":"{task_uid}"}}"#);
        let (out2, _, c2) = run_client(&m.control, &["raw", "task_result", &p]);
        assert_eq!(c2, 0);
        if out2.contains(r#""status": "completed""#) {
            assert!(
                !out2.contains("exit_status=success"),
                "abort should NOT yield exit_status=success: {out2}"
            );
            assert!(
                out2.contains("exit_status=abort") || out2.contains("exit_status=fail"),
                "expected exit_status=abort|fail after re abort, got {out2}"
            );
            got_completed = true;
            break;
        }
    }
    assert!(
        got_completed,
        "lua_eval task did not honor re_abort within 3s — plan would have taken 5s otherwise"
    );
}

#[test]
fn checkpoint_hook_records_on_run() {
    // Verifies the checkpoint persistence path:
    // - Spawn `bsrs qs-manager` with `--checkpoints <tmp>`.
    // - Run a `count` plan via the queue (which emits Checkpoints
    //   between iterations).
    // - Read the JSONL file; assert ≥1 record with our run's uid.
    let md_dir = tempfile::tempdir().unwrap();
    let md_path = md_dir.path().join("metadata.json").display().to_string();
    let mut m = spawn_manager_md(Some(&md_path), &[], &[]);
    let control = m.control.clone();
    let ckpt_path = m.checkpoints.clone();

    // env_open then drive a Lua plan that yields explicit
    // Checkpoint Msgs (the canned `count` plan does not).
    let (_, _, c) = run_client(&control, &["environment", "open"]);
    assert_eq!(c, 0);
    let lua = r#"
local function ckpt_test()
    coroutine.yield(msg.open_run({plan_name = "ckpt_test"}))
    for i = 1, 3 do
        coroutine.yield(msg.checkpoint())
    end
    coroutine.yield(msg.close_run("success"))
end
return tostring(RE:run(plan(ckpt_test)))
"#;
    let params = format!(r#"{{"source":{}}}"#, serde_json::json!(lua));
    let (out, _, c) = run_client(&control, &["raw", "lua_eval", &params]);
    assert_eq!(c, 0, "lua_eval submit: {out}");

    // Wait for the lua_eval task to finish (poll at least one
    // task_status). With 3 checkpoints, the run completes quickly.
    let task_uid = out
        .lines()
        .find_map(|l| {
            l.trim()
                .strip_prefix(r#""task_uid": ""#)
                .and_then(|s| s.strip_suffix(r#"""#))
        })
        .map(str::to_string)
        .unwrap_or_else(|| panic!("no task_uid in: {out}"));
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        sleep(Duration::from_millis(100));
        let p = format!(r#"{{"task_uid":"{task_uid}"}}"#);
        let (out2, _, _) = run_client(&control, &["raw", "task_result", &p]);
        if out2.contains(r#""status": "completed""#) {
            break;
        }
    }

    // Stop the daemon so its journal is complete; its files go with `m`.
    let _ = m.child.kill();
    let _ = m.child.wait();

    // Verify the JSONL file has at least one record.
    let text = std::fs::read_to_string(&ckpt_path)
        .unwrap_or_else(|e| panic!("checkpoint file {ckpt_path} missing: {e}"));
    let lines: Vec<&str> = text.lines().filter(|l| !l.trim().is_empty()).collect();
    assert!(
        !lines.is_empty(),
        "expected ≥1 checkpoint record in {ckpt_path}, got: {text:?}"
    );
    // Each line is JSON with the expected shape.
    let last: serde_json::Value =
        serde_json::from_str(lines.last().unwrap()).expect("last record JSON");
    assert!(last.get("timestamp_ns").is_some());
    assert!(last.get("bsrs_version").is_some());
}
