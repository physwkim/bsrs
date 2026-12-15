//! `bsrs console` — a fused local Lua REPL **and** a bsrs-qs server sharing
//! one `RunEngine`.
//!
//! One process presents two faces onto a single engine + queue + device
//! registry:
//!
//! - a local, interactive Lua prompt (the `bsrs repl` surface), driven on the
//!   main thread;
//! - the bluesky-queueserver control (REP) + document (PUB) sockets, so remote
//!   `bsrs qs …` clients — and the `lua_eval` RPC — drive the *same* engine.
//!
//! ## One path in
//!
//! The prompt is a client of the console's own server: each input, `--init`
//! and `:script` is a `lua_eval` on its control socket. It passes the
//! permission check, reaches the request stream and holds the manager in
//! `executing_task` like a remote cell, and runs in the one Lua state remote
//! cells run in, on the engine the slot holds. Completion and `name?` read
//! that state.
//!
//! The engine, the plan queue, the device registry and the document stream
//! (the engine owns the PUB sink) are the server's; the prompt has none of
//! its own.
//!
//! ## Environment lifecycle
//!
//! The console **pre-opens** the environment at startup: it builds the engine,
//! seeds the shared slot, and marks the qs state `idle`, so the prompt can
//! drive `RE` immediately and remote `status` reports the environment open. A
//! remote `environment_open` therefore reports already-open. Remote
//! `environment_close` is out of scope for this prototype — the console owns the
//! environment for its lifetime.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use bsrs::backends::soft::{SoftDetector, SoftMotor};
use bsrs::callbacks::ZmqDocumentSink;
use bsrs::core::msg::ReadableObj;
use bsrs::core::runtime::bsrs_runtime;
use bsrs::engine::md_file::default_path as default_md_path;
use bsrs::engine::{DocumentSink, RunEngine};
use bsrs::host::checkpoint_store::{default_path as default_ckpt_path, JsonlCheckpointStore};
use bsrs::host::manager_lua::ManagerLuaState;
use bsrs::qs::{EState, PersistMetadata, Registry, Server, ServerShutdown};
use clap::Args;
use omq::blocking::Socket;
use omq::{Message, Options, SocketType};
use serde_json::{json, Value};
use tokio::sync::Mutex as TMutex;

use crate::repl::Session;

/// Arguments for `bsrs console`.
#[derive(Args, Debug)]
pub struct ConsoleArgs {
    /// Control REP socket address (bluesky-queueserver control port).
    #[arg(long, default_value = "tcp://127.0.0.1:60615")]
    control: String,

    /// Document PUB socket address. A bluesky `RemoteDispatcher` connects here
    /// to receive documents from plans run at the local prompt *or* from the
    /// queue. Owned by the pre-opened engine (the server does not bind it).
    #[arg(long, default_value = "tcp://127.0.0.1:60625")]
    documents: String,

    /// Optional request PUB address. Every request the permission check
    /// admits is published there (topic `QS_Request`; method, params
    /// without credentials, api_key fingerprint, group, outcome).
    #[arg(long)]
    requests: Option<String>,

    /// Register `n` `SoftDetector`s named `det1`, `det2`, … (0 to skip).
    #[arg(long, default_value_t = 1)]
    soft_detectors: usize,

    /// Register `n` `SoftMotor`s named `m1`, `m2`, … (0 to skip).
    #[arg(long, default_value_t = 1)]
    soft_motors: usize,

    /// Optional permissions.toml path gating JSON-RPC methods by user group.
    #[arg(long)]
    permissions: Option<PathBuf>,

    /// Optional checkpoint JSONL path (default `~/.bsrs/checkpoints.jsonl`).
    #[arg(long)]
    checkpoints: Option<PathBuf>,

    /// File `RE.md` is kept in, so `scan_id` carries on across restarts.
    /// Default: a file beside the checkpoint journal, named after
    /// `--control`, so no two daemons share one by default.
    #[arg(long)]
    metadata: Option<PathBuf>,

    /// Optional Lua file executed before the prompt opens (a `~/.bsrsrc.lua`).
    #[arg(long)]
    init: Option<PathBuf>,

    /// API key the prompt's cells are sent with; default `BSRS_QS_API_KEY`.
    /// With `--permissions` it must name an admin group: `lua_eval` is
    /// admin-only.
    #[arg(long)]
    api_key: Option<String>,
}

/// Entry point — returns a process exit code. Runs from a sync context (like
/// `repl::run`): the prompt blocks on its cells while the qs server runs on the
/// bsrs runtime.
pub fn run(args: ConsoleArgs) -> i32 {
    // Logs to stderr so they do not corrupt the prompt on stdout.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .compact()
        .try_init();

    // Bootstrap CA before any runtime is entered (mirrors repl/manager), so a
    // later `ca_*` factory does not trip the nested-runtime check.
    #[cfg(feature = "ca")]
    bsrs::host::ca_devices::bootstrap_ca();

    let mut console = match open(&args) {
        Ok(c) => c,
        Err(code) => return code,
    };
    eprintln!(
        "bsrs console: qs server listening\n  control:   {}\n  documents: {}",
        console.session.control, args.documents
    );
    if let Some(addr) = &console.request_endpoint {
        eprintln!("  requests:  {addr}");
    }
    if let Some(path) = &args.init {
        if let Err(e) = console.session.script(path) {
            eprintln!("bsrs console: --init failed: {e}");
            console.shutdown.shutdown();
            return 1;
        }
    }
    let code = crate::repl::interactive_loop(&mut console.session);
    // Leaving the prompt tears down the server.
    console.shutdown.shutdown();
    code
}

/// A running console: its server, and the prompt's session on it.
struct Console {
    session: ServerSession,
    shutdown: ServerShutdown,
    request_endpoint: Option<String>,
}

/// Pre-open the environment, start the server on it, and connect the
/// prompt's session to the server's control socket. `Err` is the exit code.
fn open(args: &ConsoleArgs) -> Result<Console, i32> {
    // 1. Device registry — shared by the queue worker and every cell. Soft
    //    devices only in this prototype (CA is a follow-up).
    let mut registry = Registry::new();
    for i in 1..=args.soft_detectors {
        let name = format!("det{i}");
        let det = SoftDetector::new(&name);
        registry.register_readable(&name, det.clone() as Arc<dyn ReadableObj>);
        registry.register_monitorable(&name, det);
    }
    for i in 1..=args.soft_motors {
        let name = format!("m{i}");
        let motor = Arc::new(SoftMotor::new(&name, Some(0.0)));
        registry.register_positioner(&name, motor);
    }
    registry.register_plan_count("count");
    registry.register_plan_mv("mv");
    registry.register_plan_scan("scan");
    registry.register_plan_rel_scan("rel_scan");

    // 2. Document PUB sink → the pre-opened engine owns it (so every plan, from
    //    a cell or the queue, publishes to the same subscribers).
    let sink = match ZmqDocumentSink::bind(&args.documents) {
        Ok(s) => Arc::new(s) as Arc<dyn DocumentSink>,
        Err(e) => {
            eprintln!(
                "bsrs console: failed to bind document PUB {}: {e}",
                args.documents
            );
            return Err(2);
        }
    };
    let re = Arc::new(RunEngine::new(vec![sink]));

    // Crash-recovery audit trail — install the checkpoint hook directly (the
    // server would install it on `environment_open`, which the console
    // pre-empts by pre-opening).
    let ckpt_path = args.checkpoints.clone().unwrap_or_else(default_ckpt_path);
    let ckpt_store = Arc::new(JsonlCheckpointStore::new(ckpt_path.clone()));
    re.set_checkpoint_hook(ckpt_store.into_hook());
    // RE.md on disk: the hook covers an environment a client reopens, and
    // the pre-opened engine, which the server never hooks, is given it here.
    let md_path = args
        .metadata
        .clone()
        .unwrap_or_else(|| default_md_path(&ckpt_path, &args.control));
    if let Err(e) = re.persist_md(md_path.clone()) {
        eprintln!("bsrs console: {e}");
        return Err(2);
    }

    // 3. Pre-seed the shared engine slot. The server and the Lua state cells
    //    run in both read this slot.
    let engine_slot = Arc::new(TMutex::new(Some(re)));
    let lua = Arc::new(ManagerLuaState::new(
        engine_slot.clone(),
        Arc::new(registry.clone()),
    ));

    // 4. Build the server sharing the slot + registry + Lua state. It must NOT
    //    bind its own PUB socket — the engine already owns `args.documents`.
    let mut sb = Server::builder()
        .control_address(&args.control)
        .without_document_socket()
        .registry(registry)
        .engine_slot(engine_slot)
        .lua_evaluator(lua.clone())
        .environment_hook(Arc::new(PersistMetadata(md_path)));
    if let Some(path) = &args.permissions {
        sb = sb.permissions_path(path.clone());
    }
    if let Some(addr) = &args.requests {
        sb = sb.request_address(addr);
    }
    let server = match sb.build() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("bsrs console: server bind failed: {e}");
            return Err(2);
        }
    };

    // Mark the pre-opened environment idle so remote `status` reports it open
    // (`worker_environment_exists` is derived from the seeded slot).
    server.state_arc().lock().unwrap().state = Some(EState::Idle);

    let control_endpoint = server.control_endpoint().to_string();
    let request_endpoint = server.request_endpoint().map(str::to_string);
    let shutdown = server.shutdown_handle();
    let _server_task = bsrs_runtime().spawn(async move {
        if let Err(e) = server.run_async().await {
            tracing::error!(target: "bsrs-console", "qs server exited with error: {e}");
        }
    });

    // 5. The prompt's session, on the server's control socket.
    let api_key = crate::client::api_key(args.api_key.as_deref());
    match ServerSession::connect(control_endpoint, api_key, lua) {
        Ok(session) => Ok(Console {
            session,
            shutdown,
            request_endpoint,
        }),
        Err(e) => {
            eprintln!("bsrs console: {e}");
            shutdown.shutdown();
            Err(2)
        }
    }
}

/// How long one request to the console's own server may take.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// The prompt's session: every input is a `lua_eval` on the console's server.
struct ServerSession {
    control: String,
    socket: Socket,
    api_key: Option<String>,
    lua: Arc<ManagerLuaState>,
}

impl ServerSession {
    fn connect(
        control: String,
        api_key: Option<String>,
        lua: Arc<ManagerLuaState>,
    ) -> Result<Self, String> {
        Ok(Self {
            socket: req_socket(&control)?,
            control,
            api_key,
            lua,
        })
    }

    /// One request and its response. A failed exchange leaves a fresh socket,
    /// as a REQ socket that missed its reply takes no further request.
    fn request(&mut self, method: &str, mut params: Value) -> Result<Value, String> {
        if let Some(key) = &self.api_key {
            params["api_key"] = json!(key);
        }
        let req = serde_json::to_vec(&json!({"method": method, "params": params}))
            .map_err(|e| format!("{method}: {e}"))?;
        let reply = self
            .socket
            .send_timeout(Message::single(req), REQUEST_TIMEOUT)
            .and_then(|()| self.socket.recv_timeout(REQUEST_TIMEOUT));
        match reply {
            Ok(m) => serde_json::from_slice(m.part_slice(0).unwrap_or_default())
                .map_err(|e| format!("{method}: {e}")),
            Err(e) => {
                self.socket = req_socket(&self.control)?;
                Err(format!("{method}: {e}"))
            }
        }
    }

    /// Run `source` as a cell, wait for its end, and print what it printed
    /// and returned.
    fn run_cell(&mut self, source: &str) -> Result<(), String> {
        let r = self.request("lua_eval", json!({ "source": source }))?;
        if r["success"] != true {
            return Err(r["msg"].as_str().unwrap_or("lua_eval refused").to_owned());
        }
        let uid = r["task_uid"].clone();
        let mut wait = Duration::from_millis(5);
        loop {
            std::thread::sleep(wait);
            wait = (wait * 2).min(Duration::from_millis(200));
            let r = self.request("task_result", json!({ "task_uid": uid }))?;
            if r["status"] == "running" {
                continue;
            }
            let result = &r["result"];
            if let Some(out) = result["stdout"].as_str().filter(|o| !o.is_empty()) {
                println!("{out}");
            }
            if result["success"] != true {
                let why = result["traceback"].as_str().filter(|t| !t.is_empty());
                let status = r["status"].as_str().unwrap_or("unknown");
                return Err(why.map_or_else(|| format!("cell {status}"), str::to_owned));
            }
            if let Some(v) = result["return_value"].as_str().filter(|v| *v != "nil") {
                println!("{v}");
            }
            return Ok(());
        }
    }
}

impl Session for ServerSession {
    fn eval(&mut self, src: &str) {
        if let Err(e) = self.run_cell(src) {
            eprintln!("error: {e}");
        }
    }

    fn script(&mut self, path: &Path) -> Result<(), String> {
        let src = std::fs::read_to_string(path).map_err(|e| format!("read {path:?}: {e}"))?;
        self.run_cell(&src)
    }

    fn with_lua<R>(&self, f: impl FnOnce(&mlua::Lua) -> R) -> Option<R> {
        self.lua.with_lua(f)
    }
}

fn req_socket(control: &str) -> Result<Socket, String> {
    let socket = omq::Context::new().blocking_socket(SocketType::Req, Options::default());
    socket
        .connect(control)
        .map_err(|e| format!("connect {control}: {e}"))?;
    Ok(socket)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(dir: &Path) -> ConsoleArgs {
        ConsoleArgs {
            control: "tcp://127.0.0.1:*".into(),
            documents: "tcp://127.0.0.1:*".into(),
            requests: Some("tcp://127.0.0.1:*".into()),
            soft_detectors: 1,
            soft_motors: 1,
            permissions: None,
            checkpoints: Some(dir.join("checkpoints.jsonl")),
            metadata: Some(dir.join("md.json")),
            init: None,
            api_key: None,
        }
    }

    /// Input at the prompt and a `:script` file each reach the request
    /// stream as a `lua_eval`, and run in the Lua state remote cells run in.
    #[test]
    fn prompt_input_is_a_lua_eval_on_the_request_stream() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("script.lua");
        std::fs::write(&script, "probe = 1").unwrap();
        let mut console = open(&args(dir.path())).unwrap();
        let sub = omq::Context::new().blocking_socket(SocketType::Sub, Options::default());
        sub.connect(console.request_endpoint.as_deref().unwrap())
            .unwrap();
        sub.subscribe(&b""[..]).unwrap();
        while sub.recv_timeout(Duration::from_millis(100)).is_err() {
            console.session.request("ping", json!({})).unwrap();
        }

        console.session.eval("x = 41");
        console.session.script(&script).unwrap();
        let mut sources = Vec::new();
        while sources.len() < 2 {
            let m = sub.recv_timeout(Duration::from_secs(3)).expect("a request");
            let record: Value = serde_json::from_slice(m.part_slice(1).unwrap()).unwrap();
            if record["method"] == "lua_eval" {
                sources.push(record["params"]["source"].clone());
            }
        }
        assert_eq!(sources, [json!("x = 41"), json!("probe = 1")]);
        let sum = console
            .session
            .with_lua(|lua| lua.load("return x + probe").eval::<i64>().unwrap());
        assert_eq!(sum, Some(42));
        console.shutdown.shutdown();
    }

    /// With `--permissions`, a prompt cell is admitted on `--api-key`'s
    /// group: refused without the key, run with an admin one.
    #[test]
    fn prompt_cells_carry_the_api_key() {
        let dir = tempfile::tempdir().unwrap();
        let permissions = dir.path().join("permissions.toml");
        std::fs::write(
            &permissions,
            r#"
            default_group = "viewer"
            [user_groups.viewer]
            read_only = true
            [user_groups.admin]
            admin = true
            allowed_plans = [".*"]
            allowed_devices = [".*"]
            [api_keys]
            "k-root" = "admin"
        "#,
        )
        .unwrap();
        let mut args = args(dir.path());
        args.permissions = Some(permissions);
        args.api_key = Some("k-root".into());
        let mut console = open(&args).unwrap();
        assert_eq!(console.session.run_cell("x = 1"), Ok(()));
        console.session.api_key = None;
        let refused = console.session.run_cell("x = 2").unwrap_err();
        assert!(refused.contains("RBAC"), "{refused}");
        console.shutdown.shutdown();
    }
}
