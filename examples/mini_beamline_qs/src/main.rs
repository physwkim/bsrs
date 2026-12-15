//! `mini-beamline-qs` — example downstream bsrs-qs daemon that
//! registers composite `Dcm` + `Table` devices alongside the plain
//! per-axis CA motors of the epics-rs mini-beamline IOC.
//!
//! Demonstrates the `bsrs::host` library API: how a beamline author
//! writes their own ophyd-style hierarchical devices in Rust and stands
//! up a queue server that exposes them through both the JSON-RPC queue
//! path *and* the daemon-side Lua REPL.
//!
//! ## Usage
//!
//! ```sh
//! # terminal 1 — the IOC (from physwkim/epics-rs)
//! ./mini_ioc examples/mini-beamline/ioc/st.cmd
//!
//! # terminal 2 — bump motor velocities (default 0.2 → 30s timeout
//! # on a 1-unit step is too slow for scans)
//! for pv in mini:{ph,edge,slit}:mtr.VELO mini:dot:mtrx.VELO mini:dot:mtry.VELO; do
//!     caput "$pv" 5
//! done
//! # put the Kohzu sequencer in Auto mode — the IOC boots in Manual
//! # mode, where the `dcm` device's energy moves are never executed
//! # and time out after 30 s
//! caput mini:KohzuModeBO Auto
//!
//! # terminal 3 — the daemon
//! cargo run -p mini-beamline-qs --release
//!
//! # terminal 4 — attach a REPL
//! cargo run -p bsrs --features cli --release -- qs \
//!     --address tcp://localhost:60615 repl
//! bsrs> dcm:move_energy_keV(8.0)
//! bsrs> dcm:locate()
//! bsrs> RE:run(scan({ph_det}, dcm, 6, 12, 7))
//! bsrs> table:move_to_xy(1.0, 2.0)
//! bsrs> table:at_xy()
//! bsrs> RE:run(count({table, ph_det}, 5))
//! ```

#![deny(missing_docs)]

mod beamline;
mod dcm;
#[cfg(test)]
#[path = "../../../crates/bsrs/tests/example_ioc/mod.rs"]
mod example_ioc;
mod table;

use std::sync::Arc;

use bsrs::engine::md_file::default_path as default_md_path;
use bsrs::engine::RunEngine;
use bsrs::host::checkpoint_store::{default_path as default_ckpt_path, JsonlCheckpointStore};
use bsrs::host::manager_lua::ManagerLuaState;
#[cfg(test)]
use bsrs::qs::ServerShutdown;
use bsrs::qs::{EnvironmentHook, PersistMetadata, Registry, Server, ServerBuilder};
use clap::Parser;
use tokio::sync::Mutex as TMutex;

/// CLI arguments. Mirror `bsrs qs-manager` but with mini-beamline
/// devices hardcoded — no `--ca-motor` flag is needed since the PVs
/// are fixed for this example.
#[derive(Parser, Debug)]
#[command(name = "mini-beamline-qs", version, about, long_about = None)]
struct Args {
    /// Control REP socket address.
    #[arg(long, default_value = "tcp://127.0.0.1:60615")]
    control: String,

    /// Document PUB socket address.
    #[arg(long, default_value = "tcp://127.0.0.1:60625")]
    documents: String,

    /// Optional checkpoint JSONL file. Defaults to
    /// `~/.bsrs/checkpoints.jsonl`.
    #[arg(long)]
    checkpoints: Option<std::path::PathBuf>,

    /// File every environment keeps `RE.md` in, so `scan_id` carries on
    /// across restarts. Default: a file beside the checkpoint journal,
    /// named after `--control`, so no two daemons share one by default.
    #[arg(long)]
    metadata: Option<std::path::PathBuf>,

    /// Optional request PUB address. Every request the permission check
    /// admits is published there (topic `QS_Request`; method, params
    /// without credentials, api_key fingerprint, group, outcome).
    #[arg(long)]
    requests: Option<String>,

    /// Optional path to a permissions.toml file that gates JSON-RPC
    /// methods by user group. Without this flag, the server runs
    /// permissive — every method is allowed for every caller.
    /// Callers identify themselves by `params.api_key`.
    #[arg(long)]
    permissions: Option<std::path::PathBuf>,

    /// Record every environment's interruptions (pause, resume, suspend)
    /// in an `interruptions` event stream: bluesky's
    /// `RE.record_interruptions = True`.
    #[arg(long)]
    record_interruptions: bool,
}

/// What each environment this daemon opens is given before it serves.
struct Prepare {
    md: PersistMetadata,
    record_interruptions: bool,
}

#[async_trait::async_trait]
impl EnvironmentHook for Prepare {
    async fn environment_opened(&self, re: &Arc<RunEngine>) -> bsrs::core::error::Result<()> {
        self.md.environment_opened(re).await?;
        re.set_record_interruptions(self.record_interruptions);
        Ok(())
    }
}

/// The server `args` asks for, over `reg`, with `RE.md` kept beside the
/// checkpoint journal `ckpt_path` unless `--metadata` names a file.
fn server_builder(args: &Args, reg: Registry, ckpt_path: &std::path::Path) -> ServerBuilder {
    let md = args
        .metadata
        .clone()
        .unwrap_or_else(|| default_md_path(ckpt_path, &args.control));
    let mut sb = Server::builder()
        .control_address(&args.control)
        .document_address(&args.documents)
        .registry(reg)
        .environment_hook(Arc::new(Prepare {
            md: PersistMetadata(md),
            record_interruptions: args.record_interruptions,
        }));
    if let Some(addr) = &args.requests {
        sb = sb.request_address(addr);
    }
    if let Some(path) = &args.permissions {
        sb = sb.permissions_path(path.clone());
    }
    sb
}

fn main() {
    // CA bootstrap must run BEFORE the tokio runtime is built (rule:
    // `ca_context()` calls `block_on` once and panics from inside an
    // active runtime). Same pattern as `bsrs qs-manager`.
    bsrs::host::ca_devices::bootstrap_ca();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    std::process::exit(rt.block_on(run(Args::parse())));
}

async fn run(args: Args) -> i32 {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .compact()
        .init();

    let mut reg = Registry::new();
    beamline::register_plans(&mut reg);
    if let Err(e) = beamline::register_devices(&mut reg).await {
        eprintln!("mini-beamline-qs: {e}");
        return 2;
    }
    tracing::info!(target: "mini-beamline-qs", "registered {:?}", reg.device_names());

    // ---- daemon-side Lua bridge + checkpoint store ----
    let engine_slot = Arc::new(TMutex::new(None));
    let registry_for_lua = Arc::new(reg.clone());
    let evaluator: Arc<dyn bsrs::qs::LuaEvaluator> =
        Arc::new(ManagerLuaState::new(engine_slot.clone(), registry_for_lua));

    let ckpt_path = args.checkpoints.clone().unwrap_or_else(default_ckpt_path);
    if let Some(prev) = JsonlCheckpointStore::latest(&ckpt_path) {
        tracing::info!(
            target: "mini-beamline-qs",
            "checkpoint store: previous record at ts={} run={:?}",
            prev.timestamp_ns,
            prev.run_uid,
        );
    }
    let ckpt_store = Arc::new(JsonlCheckpointStore::new(ckpt_path.clone()));
    let ckpt_hook = ckpt_store.into_hook();

    let server = match server_builder(&args, reg, &ckpt_path)
        .engine_slot(engine_slot)
        .lua_evaluator(evaluator)
        .checkpoint_hook(ckpt_hook)
        .build()
    {
        Ok(s) => s,
        Err(e) => {
            eprintln!("mini-beamline-qs: bind failed: {e}");
            return 2;
        }
    };
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            eprintln!("\nmini-beamline-qs: shutting down");
            shutdown.shutdown();
        }
    });

    println!(
        "mini-beamline-qs listening:\n  control:   {}\n  documents: {}",
        args.control, args.documents
    );
    if let Some(addr) = server.request_endpoint() {
        println!("  requests:  {addr}");
    }
    match server.run_async().await {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("mini-beamline-qs: {e}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use omq::blocking::Socket;
    use omq::{Message, Options, SocketType};
    use serde_json::{json, Value};

    use super::*;

    const T: Duration = Duration::from_secs(3);

    /// The command line `flags`, on free ports.
    fn args(flags: &[&str]) -> Args {
        let mut line = vec![
            "mini-beamline-qs",
            "--control",
            "tcp://127.0.0.1:*",
            "--documents",
            "tcp://127.0.0.1:*",
        ];
        line.extend(flags);
        Args::try_parse_from(line).unwrap()
    }

    /// The server `flags` asks for, over no devices.
    fn start(flags: &[&str], dir: &std::path::Path) -> (Server, ServerShutdown) {
        let server = server_builder(&args(flags), Registry::new(), &dir.join("ckpt.jsonl"))
            .build()
            .unwrap();
        let shutdown = server.shutdown_handle();
        (server, shutdown)
    }

    fn run(server: Server) {
        tokio::spawn(async move {
            let _ = server.run_async().await;
        });
    }

    fn rpc(req: &Socket, method: &str, params: Value) -> Value {
        let body = json!({"method": method, "params": params});
        req.send_timeout(Message::single(serde_json::to_vec(&body).unwrap()), T)
            .unwrap();
        let reply = req.recv_timeout(T).unwrap();
        serde_json::from_slice(reply.part_slice(0).unwrap()).unwrap()
    }

    fn connect(kind: SocketType, at: &str) -> Socket {
        let socket = omq::Context::new().blocking_socket(kind, Options::default());
        socket.connect(at).unwrap();
        socket
    }

    fn listed(reply: &Value, key: &str) -> Vec<String> {
        let mut names: Vec<String> = reply[key].as_object().unwrap().keys().cloned().collect();
        names.sort();
        names
    }

    fn sorted(names: impl IntoIterator<Item = impl Into<String>>) -> Vec<String> {
        let mut names: Vec<String> = names.into_iter().map(Into::into).collect();
        names.sort();
        names
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn plans_allowed_lists_every_plan() {
        let dir = tempfile::tempdir().unwrap();
        let mut reg = Registry::new();
        beamline::register_plans(&mut reg);
        let server = server_builder(&args(&[]), reg, &dir.path().join("ckpt.jsonl"))
            .build()
            .unwrap();
        let shutdown = server.shutdown_handle();
        run(server);
        let req = connect(SocketType::Req, shutdown.control_endpoint());
        let r = rpc(&req, "plans_allowed", json!({}));
        assert_eq!(
            listed(&r, "plans_allowed"),
            sorted(beamline::PLANS.map(|(n, _)| n)),
            "{r}"
        );
        shutdown.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs BSRS_EPICS_RS; see crates/bsrs/tests/example_ioc"]
    async fn every_device_is_allowed_and_a_2d_grid_scan_runs_on_the_ioc() {
        crate::example_ioc::boot("mini-ioc", "mini-beamline");
        let dir = tempfile::tempdir().unwrap();
        let mut reg = Registry::new();
        beamline::register_plans(&mut reg);
        beamline::register_devices(&mut reg).await.unwrap();
        let motors = reg.clone();
        let server = server_builder(&args(&[]), reg, &dir.path().join("ckpt.jsonl"))
            .build()
            .unwrap();
        let shutdown = server.shutdown_handle();
        run(server);
        let req = connect(SocketType::Req, shutdown.control_endpoint());

        let r = rpc(&req, "devices_allowed", json!({}));
        let devices = listed(&r, "devices_allowed");
        let named = beamline::MOTORS
            .iter()
            .chain(&beamline::READABLES)
            .map(|(n, _)| *n)
            .chain(["dot_det", "dcm", "table"]);
        for name in named {
            assert!(devices.iter().any(|d| d == name), "{name}: {r}");
        }

        assert_eq!(rpc(&req, "environment_open", json!({}))["success"], true);
        let item = json!({"item": {"item_type": "plan", "name": "grid_scan",
            "args": [["ph_det", "dot_det"], "dot_mtrx", -10, 10, 3, "dot_mtry", -5, 5, 2],
            "kwargs": {"snake_axes": true}}});
        let r = rpc(&req, "queue_item_add", item);
        assert_eq!(r["success"], true, "{r}");
        assert_eq!(rpc(&req, "queue_start", json!({}))["success"], true);
        let item = loop {
            let history = rpc(&req, "history_get", json!({}));
            if let Some(item) = history["items"].get(0) {
                break item.clone();
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        };
        assert_eq!(item["result"]["exit_status"], "success", "{item}");
        assert_eq!(item["result"]["run_uids"].as_array().map(Vec::len), Some(1));
        for (motor, last) in [("dot_mtrx", 10.0), ("dot_mtry", 5.0)] {
            let at = motors.locatable(motor).unwrap().locate_dyn().await.unwrap();
            assert!((at.readback - last).abs() < 0.01, "{motor} at {at:?}");
        }
        shutdown.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn requests_publishes_each_admitted_request_only_when_given() {
        let dir = tempfile::tempdir().unwrap();
        let (server, shutdown) = start(&[], dir.path());
        assert_eq!(server.request_endpoint(), None);
        drop((server, shutdown));

        let (server, shutdown) = start(&["--requests", "tcp://127.0.0.1:*"], dir.path());
        let at = server.request_endpoint().expect("bound").to_owned();
        run(server);
        let req = connect(SocketType::Req, shutdown.control_endpoint());
        let sub = omq::Context::new().blocking_socket(SocketType::Sub, Options::default());
        sub.subscribe(bsrs::qs::REQUEST_TOPIC.as_bytes()).unwrap();
        sub.connect(at.as_str()).unwrap();
        // A PUB drops messages until the subscription lands.
        let published = (0..25).find_map(|_| {
            rpc(&req, "status", json!({}));
            sub.recv_timeout(Duration::from_millis(200)).ok()
        });
        let m = published.expect("a request is published");
        let m: Value = serde_json::from_slice(m.part_slice(1).unwrap()).unwrap();
        assert_eq!(m["method"], "status");
        shutdown.shutdown();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn permissions_admits_a_write_only_with_its_groups_key() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("permissions.toml");
        let toml = r#"
            default_group = "viewer"
            [user_groups.viewer]
            read_only = true
            [user_groups.gate]
            allowed_plans = [".*"]
            allowed_devices = [".*"]
            [api_keys]
            "gate-key" = "gate"
        "#;
        std::fs::write(&file, toml).unwrap();
        let file = file.to_str().unwrap();
        for (flags, anyone, keyed) in [
            (&[][..], true, true),
            (&["--permissions", file][..], false, true),
        ] {
            let (server, shutdown) = start(flags, dir.path());
            run(server);
            let req = connect(SocketType::Req, shutdown.control_endpoint());
            let r = rpc(&req, "queue_clear", json!({}));
            assert_eq!(r["success"], anyone, "{flags:?}: {r}");
            let r = rpc(&req, "queue_clear", json!({"api_key": "gate-key"}));
            assert_eq!(r["success"], keyed, "{flags:?}: {r}");
            shutdown.shutdown();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn record_interruptions_holds_for_every_environment_opened() {
        let dir = tempfile::tempdir().unwrap();
        for (flags, recorded) in [(&[][..], false), (&["--record-interruptions"][..], true)] {
            let slot = Arc::new(TMutex::new(None));
            let ckpt = dir.path().join("ckpt.jsonl");
            let server = server_builder(&args(flags), Registry::new(), &ckpt)
                .engine_slot(slot.clone())
                .build()
                .unwrap();
            let shutdown = server.shutdown_handle();
            run(server);
            let req = connect(SocketType::Req, shutdown.control_endpoint());
            for _ in 0..2 {
                assert_eq!(rpc(&req, "environment_open", json!({}))["success"], true);
                let re = loop {
                    if let Some(re) = slot.lock().await.clone() {
                        break re;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                };
                assert_eq!(re.record_interruptions_enabled(), recorded, "{flags:?}");
                assert_eq!(rpc(&req, "environment_close", json!({}))["success"], true);
                while slot.lock().await.is_some() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
            shutdown.shutdown();
        }
    }
}
