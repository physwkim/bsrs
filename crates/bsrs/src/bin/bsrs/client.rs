//! `bsrs qs <subcommand>` — REQ client for a running bsrs-qs server.

use std::time::Duration;

use clap::{Args, Subcommand};
use omq::blocking::Socket;
use omq::{CurveKeypair, CurvePublicKey, Message, Options, SocketType};
use serde_json::{json, Value};

/// Top-level args for `bsrs qs`.
#[derive(Args, Debug)]
pub struct ClientArgs {
    /// Control REP socket address of the running bsrs-qs server.
    #[arg(long, default_value = "tcp://localhost:60615", global = true)]
    address: String,

    /// REQ send and recv timeout in milliseconds; negative waits forever.
    #[arg(long, default_value_t = 5_000, global = true)]
    timeout_ms: i32,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// Health-check ping.
    Ping,
    /// Server status: state, queue length, plans run / failed.
    Status,
    /// `config_get` — implementation + version metadata.
    Config,
    /// Open or close the engine environment.
    #[command(subcommand)]
    Environment(EnvCmd),
    /// Queue operations (add / get / remove / start / stop / mode).
    #[command(subcommand)]
    Queue(QueueCmd),
    /// RunEngine control (pause / resume / abort / halt / stop /
    /// metadata / runs).
    #[command(subcommand)]
    Re(ReCmd),
    /// List allowed / existing plans / devices.
    #[command(subcommand)]
    Allowed(AllowedCmd),
    /// Plan history (`history_get` / `history_clear`).
    #[command(subcommand)]
    History(HistoryCmd),
    /// Lock manager (`lock` / `lock_info` / `unlock`).
    #[command(subcommand)]
    Lock(LockCmd),
    /// Inspect a registered device — dumps the device's current state
    /// as JSON (setpoint / readback / connected / kind / etc.). Calls
    /// `NamedObj::inspect_dyn` on the server side; sync, no I/O.
    Inspect {
        /// Device name as registered server-side.
        name: String,
    },
    /// Attach to a running bsrs-qs daemon for an interactive Lua
    /// REPL. Each line is sent to the server's `lua_eval` RPC; the
    /// server runs it against the daemon's shared mlua state and the
    /// client polls `task_status` / `task_result` until the eval
    /// completes. Requires the server to be built with a Lua
    /// evaluator (the default `bsrs qs-manager` does this).
    Repl {
        /// API key for RBAC (`lua_eval` is admin-class). Overrides
        /// `BSRS_QS_API_KEY`, which every subcommand reads and which keeps
        /// the key out of the process list.
        #[arg(long)]
        api_key: Option<String>,
        /// Skip the auto `environment_open` at start.
        #[arg(long)]
        no_env_open: bool,
        /// Polling interval (ms) between `task_status` checks.
        #[arg(long, default_value_t = 50)]
        poll_ms: u64,
    },
    /// Send a raw JSON-RPC method by name. Fallback for any method not
    /// exposed by a dedicated subcommand.
    Raw {
        /// Method name to call.
        method: String,
        /// Optional JSON params object (default `{}`).
        #[arg(default_value = "{}")]
        params: String,
    },
}

#[derive(Subcommand, Debug)]
enum EnvCmd {
    /// `environment_open` — instantiate a fresh `RunEngine`.
    Open,
    /// `environment_close` — drop the engine.
    Close,
    /// `environment_destroy` — force-drop without checks (bsrs aliases
    /// to `environment_close`).
    Destroy,
    /// `environment_update` — refresh registry (no-op in bsrs).
    Update,
}

#[derive(Subcommand, Debug)]
enum QueueCmd {
    /// Add a plan to the queue. ARGS are passed positionally to the
    /// plan factory. For example: `queue add count det1 5`.
    Add {
        /// Plan name (must be registered server-side, e.g. `count`).
        plan: String,
        /// Positional args. Strings stay strings; numeric strings are
        /// parsed as numbers.
        #[arg(num_args = 0..)]
        args: Vec<String>,
    },
    /// `queue_get` — list queued items.
    Get,
    /// Remove an item by `item_uid`.
    Remove {
        /// `item_uid` to remove.
        uid: String,
    },
    /// `queue_clear` — drop all queued items.
    Clear,
    /// `queue_item_get` — fetch one queued item by uid.
    Item {
        /// `item_uid` to fetch.
        uid: String,
    },
    /// `queue_item_move` — reorder by uid.
    Move {
        /// `item_uid` to move.
        uid: String,
        /// Destination position (`front`, `back`, or 0-based index).
        pos_dest: String,
    },
    /// `queue_item_execute` — run a one-off plan without queueing.
    Execute {
        /// Plan name.
        plan: String,
        /// Positional args.
        #[arg(num_args = 0..)]
        args: Vec<String>,
    },
    /// `queue_start` — begin executing the queue.
    Start,
    /// `queue_stop` — halt the queue worker after the current item.
    Stop,
    /// `queue_stop_cancel` — cancel a pending stop.
    StopCancel,
    /// `queue_autostart` — toggle the autostart flag.
    Autostart {
        /// `enable` or `disable`.
        #[arg(value_parser = ["enable", "disable"])]
        option: String,
    },
    /// `queue_mode_set` — set queue mode flags. The arg is a JSON object,
    /// e.g. `'{"loop": true}'`.
    Mode {
        /// JSON object describing the mode.
        mode: String,
    },
}

#[derive(Subcommand, Debug)]
enum ReCmd {
    /// `re_pause [--deferred]`.
    Pause {
        /// Pause at the next checkpoint (deferred). Default = immediate.
        #[arg(long)]
        deferred: bool,
    },
    /// `re_resume`.
    Resume,
    /// `re_abort`.
    Abort,
    /// `re_halt`.
    Halt,
    /// `re_stop` — graceful stop, closes run with `success` status.
    Stop,
    /// `re_runs` — list recent run UIDs.
    Runs,
    /// `re_metadata` — get / set `RE.md`.
    Metadata {
        /// Optional JSON object to merge into `RE.md`. If absent, returns
        /// the current metadata.
        #[arg(long)]
        set: Option<String>,
    },
}

#[derive(Subcommand, Debug)]
enum AllowedCmd {
    /// `plans_allowed`.
    Plans,
    /// `plans_existing` — superset of plans_allowed (bsrs has no
    /// permissions filter, so they match).
    PlansExisting,
    /// `devices_allowed`.
    Devices,
    /// `devices_existing`.
    DevicesExisting,
}

#[derive(Subcommand, Debug)]
enum HistoryCmd {
    /// `history_get`.
    Get,
    /// `history_clear`.
    Clear,
}

#[derive(Subcommand, Debug)]
enum LockCmd {
    /// `lock` — install a lock with the given key. At least one of
    /// `--queue` or `--environment` must be set.
    Apply {
        /// Lock key string. Required to unlock.
        key: String,
        /// Lock the queue subsystem.
        #[arg(long)]
        queue: bool,
        /// Lock the environment subsystem.
        #[arg(long)]
        environment: bool,
        /// Free-form note.
        #[arg(long)]
        note: Option<String>,
        /// User name.
        #[arg(long)]
        user: Option<String>,
    },
    /// `lock_info` — current lock state.
    Info,
    /// `unlock` — release the lock (key must match).
    Release {
        /// Lock key to verify.
        key: String,
    },
}

/// Entry point — returns process exit code.
pub async fn run(args: ClientArgs) -> i32 {
    // Repl takes its own long-lived loop; everything else is a
    // single REQ-REP round-trip.
    if let Cmd::Repl { .. } = &args.cmd {
        return tokio::task::spawn_blocking(move || repl::run_repl(args))
            .await
            .unwrap_or(1);
    }
    let result = tokio::task::spawn_blocking(move || dispatch(args))
        .await
        .unwrap_or_else(|_| Err("client task panicked".into()));
    match result {
        Ok(value) => {
            if let Ok(s) = serde_json::to_string_pretty(&value) {
                println!("{s}");
            } else {
                println!("{value}");
            }
            0
        }
        Err(e) => {
            eprintln!("bsrs qs: {e}");
            1
        }
    }
}

mod repl {
    use super::{recv, req_socket, send, timeout, ClientArgs, Cmd};
    use omq::blocking::Socket;
    use omq::Message;
    use serde_json::{json, Value};
    use std::time::Duration;

    pub fn run_repl(args: ClientArgs) -> i32 {
        let (api_key, no_env_open, poll_ms) = match &args.cmd {
            Cmd::Repl {
                api_key,
                no_env_open,
                poll_ms,
            } => (super::api_key(api_key.as_deref()), *no_env_open, *poll_ms),
            _ => unreachable!(),
        };

        let timeout = timeout(args.timeout_ms);
        let mut sock = match req_socket(&args.address) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("bsrs qs repl: {e}");
                return 1;
            }
        };

        // Optional: open environment.
        if !no_env_open {
            let env_params = match &api_key {
                Some(k) => json!({"api_key": k}),
                None => json!({}),
            };
            match send_resilient(
                &mut sock,
                &args.address,
                timeout,
                "environment_open",
                env_params,
            ) {
                Ok(v) => {
                    if v.get("error").is_some()
                        && !v["error"]["message"]
                            .as_str()
                            .unwrap_or("")
                            .contains("already")
                    {
                        eprintln!("environment_open warning: {v}");
                    }
                }
                Err(e) => {
                    eprintln!("environment_open: {e}");
                    return 1;
                }
            }
        }

        println!(
            "bsrs qs repl — connected to {}\n  type Lua expressions, Ctrl-D to exit",
            args.address
        );

        let mut rl = match rustyline::DefaultEditor::new() {
            Ok(r) => r,
            Err(e) => {
                eprintln!("rustyline: {e}");
                return 1;
            }
        };
        let history_path = std::env::var_os("HOME").map(|h| {
            let mut p = std::path::PathBuf::from(h);
            p.push(".bsrs_qs_repl_history");
            p
        });
        if let Some(p) = &history_path {
            let _ = rl.load_history(p);
        }

        loop {
            let line = match rl.readline("qs> ") {
                Ok(l) => l,
                Err(rustyline::error::ReadlineError::Eof)
                | Err(rustyline::error::ReadlineError::Interrupted) => {
                    println!();
                    break;
                }
                Err(e) => {
                    eprintln!("readline: {e}");
                    break;
                }
            };
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let _ = rl.add_history_entry(trimmed);

            // Submit lua_eval and poll until done.
            let mut params = json!({"source": trimmed});
            if let Some(k) = &api_key {
                params["api_key"] = json!(k);
            }
            let resp = match send_resilient(&mut sock, &args.address, timeout, "lua_eval", params) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("lua_eval: {e}");
                    continue;
                }
            };
            if !resp["success"].as_bool().unwrap_or(true) {
                eprintln!("error: {}", resp["msg"].as_str().unwrap_or("unknown error"));
                continue;
            }
            let task_uid = match resp["task_uid"].as_str() {
                Some(s) => s.to_string(),
                None => {
                    eprintln!("lua_eval: no task_uid in response: {resp}");
                    continue;
                }
            };

            // Poll task_status.
            let mut status_params = json!({"task_uid": &task_uid});
            if let Some(k) = &api_key {
                status_params["api_key"] = json!(k);
            }
            loop {
                std::thread::sleep(Duration::from_millis(poll_ms));
                let s = match send_resilient(
                    &mut sock,
                    &args.address,
                    timeout,
                    "task_status",
                    status_params.clone(),
                ) {
                    Ok(v) => v,
                    Err(e) => {
                        eprintln!("task_status: {e}");
                        break;
                    }
                };
                let st = s["status"].as_str().unwrap_or("?");
                if st == "running" {
                    continue;
                }
                // Fetch the result.
                let r = match send_resilient(
                    &mut sock,
                    &args.address,
                    timeout,
                    "task_result",
                    status_params.clone(),
                ) {
                    Ok(v) => v,
                    Err(e) => {
                        eprintln!("task_result: {e}");
                        break;
                    }
                };
                let stdout = r["result"]["stdout"].as_str().unwrap_or("");
                let return_value = r["result"]["return_value"].as_str();
                let success = r["result"]["success"].as_bool().unwrap_or(false);
                let traceback = r["result"]["traceback"].as_str().unwrap_or("");
                if !stdout.is_empty() {
                    println!("{stdout}");
                }
                if success {
                    if let Some(rv) = return_value {
                        if rv != "nil" {
                            println!("=> {rv}");
                        }
                    }
                } else {
                    eprintln!("error: {traceback}");
                }
                break;
            }
        }

        if let Some(p) = &history_path {
            let _ = rl.save_history(p);
        }
        0
    }

    /// A failed exchange: a socket failure leaves the REQ socket unusable,
    /// a codec failure does not.
    enum SendError {
        Socket(String),
        Codec(String),
    }

    /// Try `send_one`; on a socket failure (a send or recv timeout, or the
    /// REQ socket stuck after a prior one) drop the socket and recreate it
    /// once. Daemon restarts mid-session otherwise wedge the REPL until the
    /// user exits.
    pub(super) fn send_resilient(
        sock: &mut Socket,
        address: &str,
        timeout: Option<Duration>,
        method: &str,
        params: Value,
    ) -> Result<Value, String> {
        match send_one(sock, timeout, method, params.clone()) {
            Ok(v) => Ok(v),
            Err(SendError::Socket(_)) => {
                *sock = req_socket(address)?;
                send_one(sock, timeout, method, params).map_err(|e| match e {
                    SendError::Socket(e) | SendError::Codec(e) => e,
                })
            }
            Err(SendError::Codec(e)) => Err(e),
        }
    }

    fn send_one(
        sock: &Socket,
        timeout: Option<Duration>,
        method: &str,
        params: Value,
    ) -> Result<Value, SendError> {
        let req = json!({"method": method, "params": params});
        let bytes =
            serde_json::to_vec(&req).map_err(|e| SendError::Codec(format!("encode: {e}")))?;
        send(sock, Message::single(bytes), timeout)
            .map_err(|e| SendError::Socket(format!("send: {e}")))?;
        let resp = recv(sock, timeout).map_err(|e| SendError::Socket(format!("recv: {e}")))?;
        serde_json::from_slice(resp.part_slice(0).unwrap_or_default())
            .map_err(|e| SendError::Codec(format!("decode: {e}")))
    }
}

/// The API key to send: `--api-key` if given, else `BSRS_QS_API_KEY`
/// (empty means unset).
pub(crate) fn api_key(flag: Option<&str>) -> Option<String> {
    flag.map(str::to_string).or_else(|| {
        std::env::var("BSRS_QS_API_KEY")
            .ok()
            .filter(|k| !k.is_empty())
    })
}

/// `--timeout-ms` as a socket timeout: a negative value is libzmq's -1,
/// no timeout.
fn timeout(ms: i32) -> Option<Duration> {
    u64::try_from(ms).ok().map(Duration::from_millis)
}

/// The REQ socket every subcommand uses. CURVE is on when
/// `QSERVER_ZMQ_PUBLIC_KEY` holds the server's public key, the variable the
/// reference `qserver` reads (qserver_cli.py:1389); empty means unset.
fn req_socket(address: &str) -> Result<Socket, String> {
    let options = match std::env::var("QSERVER_ZMQ_PUBLIC_KEY") {
        Ok(key) if !key.is_empty() => {
            let server = CurvePublicKey::from_z85(&key)
                .map_err(|e| format!("QSERVER_ZMQ_PUBLIC_KEY: {e}"))?;
            // The server admits any client key (no authenticator), so a
            // fresh pair per socket is enough.
            Options::default().curve_client(CurveKeypair::generate(), server)
        }
        Ok(_) | Err(std::env::VarError::NotPresent) => Options::default(),
        Err(e) => return Err(format!("QSERVER_ZMQ_PUBLIC_KEY: {e}")),
    };
    let sock = omq::Context::new().blocking_socket(SocketType::Req, options);
    sock.connect(address)
        .map_err(|e| format!("connect {address}: {e}"))?;
    Ok(sock)
}

fn send(sock: &Socket, msg: Message, timeout: Option<Duration>) -> omq::Result<()> {
    match timeout {
        Some(t) => sock.send_timeout(msg, t),
        None => sock.send(msg),
    }
}

fn recv(sock: &Socket, timeout: Option<Duration>) -> omq::Result<Message> {
    match timeout {
        Some(t) => sock.recv_timeout(t),
        None => sock.recv(),
    }
}

fn dispatch(args: ClientArgs) -> Result<Value, String> {
    let (method, params): (String, Value) = match args.cmd {
        Cmd::Ping => ("ping".into(), json!({})),
        Cmd::Status => ("status".into(), json!({})),
        Cmd::Config => ("config_get".into(), json!({})),
        Cmd::Environment(EnvCmd::Open) => ("environment_open".into(), json!({})),
        Cmd::Environment(EnvCmd::Close) => ("environment_close".into(), json!({})),
        Cmd::Environment(EnvCmd::Destroy) => ("environment_destroy".into(), json!({})),
        Cmd::Environment(EnvCmd::Update) => ("environment_update".into(), json!({})),
        Cmd::Queue(QueueCmd::Add { plan, args }) => (
            "queue_item_add".into(),
            json!({
                "item": {
                    "name": plan,
                    "args": parse_positional_args(&args),
                }
            }),
        ),
        Cmd::Queue(QueueCmd::Get) => ("queue_get".into(), json!({})),
        Cmd::Queue(QueueCmd::Remove { uid }) => ("queue_item_remove".into(), json!({"uid": uid})),
        Cmd::Queue(QueueCmd::Clear) => ("queue_clear".into(), json!({})),
        Cmd::Queue(QueueCmd::Item { uid }) => ("queue_item_get".into(), json!({"uid": uid})),
        Cmd::Queue(QueueCmd::Move { uid, pos_dest }) => {
            let pd = if let Ok(n) = pos_dest.parse::<u64>() {
                Value::from(n)
            } else {
                Value::String(pos_dest)
            };
            (
                "queue_item_move".into(),
                json!({"uid": uid, "pos_dest": pd}),
            )
        }
        Cmd::Queue(QueueCmd::Execute { plan, args }) => (
            "queue_item_execute".into(),
            json!({
                "item": {
                    "name": plan,
                    "args": parse_positional_args(&args),
                }
            }),
        ),
        Cmd::Queue(QueueCmd::Start) => ("queue_start".into(), json!({})),
        Cmd::Queue(QueueCmd::Stop) => ("queue_stop".into(), json!({})),
        Cmd::Queue(QueueCmd::StopCancel) => ("queue_stop_cancel".into(), json!({})),
        Cmd::Queue(QueueCmd::Autostart { option }) => (
            "queue_autostart".into(),
            json!({"enable": option == "enable"}),
        ),
        Cmd::Queue(QueueCmd::Mode { mode }) => {
            let parsed: Value =
                serde_json::from_str(&mode).map_err(|e| format!("invalid mode JSON: {e}"))?;
            ("queue_mode_set".into(), json!({"mode": parsed}))
        }
        Cmd::Re(ReCmd::Pause { deferred }) => (
            "re_pause".into(),
            json!({"option": if deferred { "deferred" } else { "immediate" }}),
        ),
        Cmd::Re(ReCmd::Resume) => ("re_resume".into(), json!({})),
        Cmd::Re(ReCmd::Abort) => ("re_abort".into(), json!({})),
        Cmd::Re(ReCmd::Halt) => ("re_halt".into(), json!({})),
        Cmd::Re(ReCmd::Stop) => ("re_stop".into(), json!({})),
        Cmd::Re(ReCmd::Runs) => ("re_runs".into(), json!({})),
        Cmd::Re(ReCmd::Metadata { set }) => match set {
            Some(s) => {
                let parsed: Value =
                    serde_json::from_str(&s).map_err(|e| format!("invalid metadata JSON: {e}"))?;
                ("re_metadata".into(), json!({"metadata": parsed}))
            }
            None => ("re_metadata".into(), json!({})),
        },
        Cmd::Allowed(AllowedCmd::Plans) => ("plans_allowed".into(), json!({})),
        Cmd::Allowed(AllowedCmd::PlansExisting) => ("plans_existing".into(), json!({})),
        Cmd::Allowed(AllowedCmd::Devices) => ("devices_allowed".into(), json!({})),
        Cmd::Allowed(AllowedCmd::DevicesExisting) => ("devices_existing".into(), json!({})),
        Cmd::History(HistoryCmd::Get) => ("history_get".into(), json!({})),
        Cmd::History(HistoryCmd::Clear) => ("history_clear".into(), json!({})),
        Cmd::Lock(LockCmd::Apply {
            key,
            queue,
            environment,
            note,
            user,
        }) => (
            "lock".into(),
            json!({
                "lock_key": key,
                "queue": queue,
                "environment": environment,
                "note": note,
                "user": user,
            }),
        ),
        Cmd::Lock(LockCmd::Info) => ("lock_info".into(), json!({})),
        Cmd::Lock(LockCmd::Release { key }) => ("unlock".into(), json!({"lock_key": key})),
        Cmd::Inspect { name } => ("device_inspect".into(), json!({"name": name})),
        // Repl is handled in `run()` before dispatch(); unreachable here.
        Cmd::Repl { .. } => return Err("internal: Repl reached dispatch".into()),
        Cmd::Raw { method, params } => {
            let parsed: Value =
                serde_json::from_str(&params).map_err(|e| format!("invalid params JSON: {e}"))?;
            (method, parsed)
        }
    };
    let mut params = params;
    if let (Some(key), Some(obj)) = (api_key(None), params.as_object_mut()) {
        // A key written into `raw` params is the caller's explicit choice.
        obj.entry("api_key").or_insert(json!(key));
    }
    let req = json!({"method": &method, "params": params});
    let bytes = serde_json::to_vec(&req).map_err(|e| format!("encode request: {e}"))?;

    let timeout = timeout(args.timeout_ms);
    let sock = req_socket(&args.address)?;
    send(&sock, Message::single(bytes), timeout)
        .map_err(|e| format!("send: {e} (server not running?)"))?;
    let msg = recv(&sock, timeout).map_err(|e| {
        format!(
            "recv: {e} (server not responding within {} ms — start `bsrs qs-manager`?)",
            args.timeout_ms
        )
    })?;
    let resp = msg.part_slice(0).unwrap_or_default();
    let value: Value = serde_json::from_slice(resp).map_err(|e| {
        format!(
            "decode response: {e}; raw = {:?}",
            String::from_utf8_lossy(resp)
        )
    })?;

    if !value["success"].as_bool().unwrap_or(true) {
        let msg = value["msg"].as_str().unwrap_or("unknown error");
        return Err(format!("server error: {msg}"));
    }
    Ok(value)
}

/// Convert positional `args: Vec<String>` to a JSON array, parsing
/// numeric strings as numbers and `true`/`false`/`null` as those typed
/// values. Anything else stays a string.
fn parse_positional_args(args: &[String]) -> Value {
    let mut out = Vec::with_capacity(args.len());
    for a in args {
        out.push(parse_one(a));
    }
    Value::Array(out)
}

fn parse_one(s: &str) -> Value {
    if s == "true" {
        Value::Bool(true)
    } else if s == "false" {
        Value::Bool(false)
    } else if s == "null" {
        Value::Null
    } else if let Ok(i) = s.parse::<i64>() {
        Value::from(i)
    } else if let Ok(f) = s.parse::<f64>() {
        Value::from(f)
    } else {
        Value::String(s.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_args_mix_strings_ints_floats_bools() {
        let v = parse_positional_args(
            &["det1", "5", "2.5", "true", "false", "null", "hello world"]
                .iter()
                .map(|s| s.to_string())
                .collect::<Vec<_>>(),
        );
        let arr = v.as_array().unwrap();
        assert_eq!(arr[0], json!("det1"));
        assert_eq!(arr[1], json!(5));
        assert_eq!(arr[2], json!(2.5));
        assert_eq!(arr[3], json!(true));
        assert_eq!(arr[4], json!(false));
        assert_eq!(arr[5], Value::Null);
        assert_eq!(arr[6], json!("hello world"));
    }

    #[test]
    fn negative_and_scientific_floats_parse() {
        assert_eq!(parse_one("-5"), json!(-5));
        assert_eq!(parse_one("-2.5"), json!(-2.5));
        assert_eq!(parse_one("1e3"), json!(1000.0));
    }

    #[test]
    fn pv_strings_remain_strings() {
        // "BL10:m1.RBV" must NOT be parsed as a number despite leading digit-like content.
        assert_eq!(parse_one("BL10:m1.RBV"), json!("BL10:m1.RBV"));
    }
}
