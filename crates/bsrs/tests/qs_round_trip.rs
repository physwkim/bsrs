//! End-to-end test: REQ → bsrs-qs REP → engine → response.
//!
//! All requests use the plain bluesky-queueserver wire format:
//!   `{"method": ..., "params": {...}}`
//! Responses are flat dicts `{"success": bool, "msg": str, ...fields...}`.

#![cfg(feature = "qs")]

use std::sync::Arc;
use std::time::Duration;

use bsrs::backends::soft::{SoftDetector, SoftMotor};
use bsrs::core::msg::{LocatableObj, ReadableObj};
use bsrs::qs::{Registry, Server, ServerShutdown};
use omq::blocking::Socket;
use omq::{CurveKeypair, CurvePublicKey, CurveSecretKey, Message, Options, SocketType};
use serde_json::{json, Value};

const RPC_TIMEOUT: Duration = Duration::from_secs(3);

/// Send a plain bluesky-queueserver request `{"method", "params"}` and return
/// the flat response dict.
fn rpc(socket: &Socket, method: &str, params: Value) -> Value {
    let req = json!({
        "method": method,
        "params": params,
    });
    socket
        .send_timeout(
            Message::single(serde_json::to_vec(&req).unwrap()),
            RPC_TIMEOUT,
        )
        .unwrap();
    let resp = socket.recv_timeout(RPC_TIMEOUT).unwrap();
    serde_json::from_slice(resp.part_slice(0).unwrap()).unwrap()
}

fn spawn_server(reg: Registry) -> ServerShutdown {
    spawn_server_inner(reg, None)
}

fn spawn_server_with_perms(reg: Registry, perms_path: std::path::PathBuf) -> ServerShutdown {
    spawn_server_inner(reg, Some(perms_path))
}

fn spawn_server_inner(reg: Registry, perms_path: Option<std::path::PathBuf>) -> ServerShutdown {
    // Bind to a wildcard loopback port; the OS assigns a free port (portable
    // to Windows, unlike unix-domain `ipc://`). The resolved control endpoint
    // is read back from the `ServerShutdown` handle for clients to connect to.
    let mut builder = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address("tcp://127.0.0.1:*")
        .registry(reg);
    if let Some(p) = perms_path {
        builder = builder.permissions_path(p);
    }
    let server = builder.build().expect("server build");
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        let _ = server.run_async().await;
    });
    shutdown
}

fn req_socket(control: &str) -> Socket {
    let req = omq::Context::new().blocking_socket(SocketType::Req, Options::default());
    req.connect(control).unwrap();
    req
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ping_works() {
    let mut reg = Registry::new();
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let req = req_socket(shutdown.control_endpoint());
    // ping returns the full status dict (same as status, ref manager.py:1888).
    let r = rpc(&req, "ping", json!({}));
    assert_eq!(r["success"], true);
    assert!(
        r["manager_state"].is_string(),
        "ping should return status dict: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn end_to_end_count_through_qs() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let req = req_socket(shutdown.control_endpoint());

    let r = rpc(&req, "environment_open", json!({}));
    assert_eq!(r["success"], true);

    let r = rpc(&req, "plans_allowed", json!({}));
    let plans = r["plans_allowed"].as_object().unwrap();
    assert!(
        plans.contains_key("count"),
        "plans_allowed should contain 'count': {r}"
    );

    let r = rpc(&req, "devices_allowed", json!({}));
    let devs = r["devices_allowed"].as_object().unwrap();
    assert!(
        devs.contains_key("det1"),
        "devices_allowed should contain 'det1': {r}"
    );

    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 3]}}),
    );
    assert_eq!(r["success"], true);
    assert_eq!(r["qsize"], 1);

    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["items_in_queue"], 1);
    assert_eq!(r["manager_state"], "idle");

    let r = rpc(&req, "queue_start", json!({}));
    assert_eq!(r["success"], true);

    let mut done = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let r = rpc(&req, "status", json!({}));
        if r["plans_run"].as_u64().unwrap_or(0) >= 1
            && r["items_in_queue"] == 0
            && r["manager_state"] == "idle"
        {
            done = true;
            break;
        }
    }
    assert!(done, "queue did not finish");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_plan_rejected() {
    let mut reg = Registry::new();
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let req = req_socket(shutdown.control_endpoint());

    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "no_such_plan", "args": []}}),
    );
    assert!(!r["success"].as_bool().unwrap_or(true));
    assert!(r["msg"].as_str().unwrap().contains("unknown plan"));

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_aborts_running_queue_task() {
    use bsrs::core::msg::Msg;
    use bsrs::core::plan::plan_box;
    use std::sync::atomic::{AtomicU64, Ordering};

    let counter = Arc::new(AtomicU64::new(0));
    let counter_for_factory = counter.clone();
    let mut reg = Registry::new();
    let factory: bsrs::qs::PlanFactory = Arc::new(move |_reg, _args| {
        let c = counter_for_factory.clone();
        Ok(plan_box(async_stream::stream! {
            loop {
                yield Msg::Sleep(Duration::from_millis(50));
                c.fetch_add(1, Ordering::SeqCst);
            }
        }))
    });
    reg.register_plan("long_loop", factory);
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let req = req_socket(shutdown.control_endpoint());
    rpc(&req, "environment_open", json!({}));
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "long_loop", "args": []}}),
    );
    rpc(&req, "queue_start", json!({}));
    tokio::time::sleep(Duration::from_millis(300)).await;

    let mid = counter.load(Ordering::SeqCst);
    assert!(mid > 0, "queue worker did not advance pre-shutdown");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(400)).await;
    let after = counter.load(Ordering::SeqCst);

    tokio::time::sleep(Duration::from_millis(500)).await;
    let later = counter.load(Ordering::SeqCst);
    assert_eq!(
        after, later,
        "queue worker continued ticking after shutdown — abort did not propagate"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_method_returns_error() {
    let mut reg = Registry::new();
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let req = req_socket(shutdown.control_endpoint());

    let r = rpc(&req, "no_such_method", json!({}));
    assert!(!r["success"].as_bool().unwrap_or(true));
    assert!(r["msg"].as_str().unwrap().contains("unknown method"));

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn config_get_returns_implementation_metadata() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let r = rpc(&req, "config_get", json!({}));
    assert_eq!(r["config"]["implementation"], "bsrs-qs");
    assert!(r["config"]["version"].is_string());
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plans_existing_matches_plans_allowed() {
    let mut reg = Registry::new();
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let allowed = rpc(&req, "plans_allowed", json!({}));
    let existing = rpc(&req, "plans_existing", json!({}));
    assert_eq!(allowed["plans_allowed"], existing["plans_existing"]);
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// QS-03: `plans_allowed` must surface each plan's real parameter schema
/// (name/kind/annotation/description), not empty stubs — clients build
/// parameter-entry forms and validate submissions from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plans_allowed_count_carries_parameter_schema() {
    let mut reg = Registry::new();
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    let r = rpc(&req, "plans_allowed", json!({}));
    let count = &r["plans_allowed"]["count"];

    // Plan-level schema: non-empty description, generator property, module.
    assert!(
        count["description"].as_str().map(|s| !s.is_empty()) == Some(true),
        "count.description must be populated: {r}"
    );
    assert_eq!(count["properties"]["is_generator"], true, "{r}");
    assert_eq!(count["module"], "bsrs_qs", "{r}");

    // Parameter schema: `detectors` then `num`, each with an inspect-style
    // `kind` dict and a type annotation.
    let params = count["parameters"].as_array().expect("parameters array");
    assert_eq!(params.len(), 2, "count has two params: {r}");

    assert_eq!(params[0]["name"], "detectors", "{r}");
    assert_eq!(params[0]["kind"]["name"], "POSITIONAL_OR_KEYWORD", "{r}");
    assert_eq!(params[0]["kind"]["value"], 1, "{r}");
    assert_eq!(
        params[0]["annotation"]["type"], "typing.List[Readable]",
        "{r}"
    );
    assert!(
        params[0]["description"].as_str().map(|s| !s.is_empty()) == Some(true),
        "detectors.description must be populated: {r}"
    );

    assert_eq!(params[1]["name"], "num", "{r}");
    assert_eq!(params[1]["kind"]["value"], 1, "{r}");
    assert_eq!(params[1]["annotation"]["type"], "int", "{r}");
    // `num` is required in bsrs → no default advertised.
    assert!(
        params[1].get("default").is_none(),
        "num has no default: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(200)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_clear_empties_queue() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    let s = rpc(&req, "status", json!({}));
    assert_eq!(s["items_in_queue"], 2);
    rpc(&req, "queue_clear", json!({}));
    let s = rpc(&req, "status", json!({}));
    assert_eq!(s["items_in_queue"], 0);
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_item_move_and_get_by_uid() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let r1 = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    let r2 = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 2]}}),
    );
    let uid_first = r1["item"]["item_uid"].as_str().unwrap().to_string();
    let uid_second = r2["item"]["item_uid"].as_str().unwrap().to_string();

    // Move the second item to the front.
    let mv = rpc(
        &req,
        "queue_item_move",
        json!({"uid": uid_second, "pos_dest": "front"}),
    );
    assert_eq!(mv["success"], true);

    // Verify queue order via queue_get.
    let q = rpc(&req, "queue_get", json!({}));
    let items = q["items"].as_array().unwrap();
    assert_eq!(items[0]["item_uid"], uid_second);
    assert_eq!(items[1]["item_uid"], uid_first);

    // queue_item_get by uid.
    let one = rpc(&req, "queue_item_get", json!({"uid": uid_first}));
    assert_eq!(one["item"]["item_uid"], uid_first);

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_populates_after_run() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    rpc(&req, "queue_start", json!({}));

    let mut done = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let s = rpc(&req, "status", json!({}));
        if s["plans_run"].as_u64().unwrap_or(0) >= 1 {
            done = true;
            break;
        }
    }
    assert!(done);

    let h = rpc(&req, "history_get", json!({}));
    let items = h["items"].as_array().unwrap();
    assert!(!items.is_empty(), "history should have at least one item");
    assert_eq!(items[0]["name"], "count");

    rpc(&req, "history_clear", json!({}));
    let h = rpc(&req, "history_get", json!({}));
    assert_eq!(h["items"].as_array().unwrap().len(), 0);

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lock_blocks_queue_ops_unless_keyed() {
    let mut reg = Registry::new();
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    let r = rpc(
        &req,
        "lock",
        json!({"lock_key": "secret", "queue": true, "user": "alice"}),
    );
    assert_eq!(r["success"], true);

    // Without lock_key — must be rejected.
    let r = rpc(&req, "queue_clear", json!({}));
    assert!(!r["success"].as_bool().unwrap_or(true));
    assert!(r["msg"].as_str().unwrap().contains("locked"));

    // With wrong key — also rejected.
    let r = rpc(&req, "queue_clear", json!({"lock_key": "wrong"}));
    assert!(!r["success"].as_bool().unwrap_or(true));
    assert!(r["msg"].as_str().unwrap().contains("locked"));

    // With correct key — allowed.
    let r = rpc(&req, "queue_clear", json!({"lock_key": "secret"}));
    assert_eq!(r["success"], true);

    // Unlock.
    let r = rpc(&req, "unlock", json!({"lock_key": "secret"}));
    assert_eq!(r["success"], true);

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn re_metadata_round_trip() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    rpc(&req, "environment_open", json!({}));
    rpc(
        &req,
        "re_metadata",
        json!({"metadata": {"operator": "alice", "beamline": "BL-7"}}),
    );
    let r = rpc(&req, "re_metadata", json!({}));
    assert_eq!(r["re_metadata"]["operator"], "alice");
    assert_eq!(r["re_metadata"]["beamline"], "BL-7");
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn not_implemented_methods_return_defined_error() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    for m in ["permissions_set", "script_upload", "manager_kill"] {
        let r = rpc(&req, m, json!({}));
        assert!(
            !r["success"].as_bool().unwrap_or(true),
            "method {m} should report failure (not implemented)"
        );
        assert!(
            r["msg"].as_str().unwrap_or("").contains("not implemented"),
            "method {m} msg should mention 'not implemented': {r}"
        );
    }
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn manager_stop_shuts_down_server() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let r = rpc(&req, "manager_stop", json!({}));
    assert_eq!(r["success"], true, "manager_stop must succeed: {r}");
    // After manager_stop the server exits its rep loop; further requests time out.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let probe = req_socket(shutdown.control_endpoint());
    probe
        .send_timeout(
            Message::single(
                serde_json::to_vec(&json!({"method": "status", "params": {}})).unwrap(),
            ),
            Duration::from_millis(300),
        )
        .unwrap();
    let gone = probe.recv_timeout(Duration::from_millis(300)).is_err();
    assert!(gone, "server should not respond after manager_stop");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_includes_bluesky_fields() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let r = rpc(&req, "status", json!({}));
    for k in [
        "manager_state",
        "items_in_queue",
        "items_in_history",
        "plans_run",
        "plans_failed",
        "worker_environment_exists",
        "queue_stop_pending",
        "queue_autostart_enabled",
        "plan_queue_uid",
        "plan_history_uid",
        "lock_info_uid",
    ] {
        assert!(!r[k].is_null(), "status missing field: {k} (got {r})");
    }
    // bluesky-queueserver's RE state is `None` with no worker environment.
    assert_eq!(r.get("re_state"), Some(&Value::Null), "{r}");
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// Status says whether every registered device is simulated.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_says_whether_the_devices_are_simulated() {
    let mut reg = Registry::new();
    reg.register_readable("det1", SoftDetector::new("det1") as Arc<dyn ReadableObj>);
    reg.register_positioner("m1", Arc::new(SoftMotor::new("m1", Some(0.0))));
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["devices_simulated"], true, "{r}");
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_task_is_not_found() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    // bluesky-queueserver's answer: never a completed, successful task.
    let r = rpc(&req, "task_status", json!({"task_uid": "anything"}));
    assert_eq!(r["status"], "not_found", "{r}");
    let r = rpc(&req, "task_result", json!({"task_uid": "anything"}));
    assert_eq!(
        (&r["status"], &r["result"]),
        (&json!("not_found"), &json!({})),
        "{r}"
    );
    let r = rpc(&req, "manager_test", json!({}));
    assert_eq!(r["success"], true);
    let r = rpc(&req, "permissions_get", json!({}));
    assert!(r["user_group_permissions"].is_object());
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_includes_manager_version() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let r = rpc(&req, "status", json!({}));
    let v = &r["manager_version"];
    assert!(v.is_string(), "manager_version should be a string, got {v}");
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn device_inspect_returns_state_json() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    let r = rpc(&req, "device_inspect", json!({"name": "det1"}));
    assert!(
        r["success"].as_bool().unwrap_or(false),
        "device_inspect should succeed: {r}"
    );
    assert_eq!(r["name"], "det1");
    assert_eq!(r["state"]["type"], "SoftDetector");
    assert_eq!(r["state"]["name"], "det1");
    assert!(r["state"]["counts"].is_number());

    // Unknown device.
    let r = rpc(&req, "device_inspect", json!({"name": "nope"}));
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "unknown device should fail: {r}"
    );
    assert!(
        r["msg"].as_str().unwrap_or("").contains("no device"),
        "expected 'no device' message, got {r}"
    );

    // Missing name param.
    let r = rpc(&req, "device_inspect", json!({}));
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "missing name should fail: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rbac_denies_mutation_for_read_only_group() {
    let toml = r#"
        default_group = "viewer"

        [user_groups.viewer]
        read_only = true
        allowed_plans = []
        allowed_devices = []

        [user_groups.admin]
        admin = true
        allowed_plans = [".*"]
        allowed_devices = [".*"]

        [api_keys]
        "admin-key" = "admin"
    "#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("permissions.toml");
    std::fs::write(&path, toml).unwrap();

    let reg = Registry::new();
    let shutdown = spawn_server_with_perms(reg, path);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // Info RPC always succeeds — even for read_only.
    let r = rpc(&req, "ping", json!({}));
    assert!(r["success"].as_bool().unwrap_or(false));

    // Mutation RPC: anonymous → denied (RBAC).
    let r = rpc(&req, "queue_clear", json!({}));
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "viewer should be denied: {r}"
    );
    assert!(
        r["msg"].as_str().unwrap_or("").contains("RBAC"),
        "viewer denial should mention RBAC: {r}"
    );

    // Mutation RPC: admin-key → succeeds.
    let r = rpc(&req, "queue_clear", json!({"api_key": "admin-key"}));
    assert!(
        r["success"].as_bool().unwrap_or(false),
        "admin should succeed: {r}"
    );

    // permissions_reload (Admin class): viewer denied, admin OK.
    let r = rpc(&req, "permissions_reload", json!({}));
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "viewer permissions_reload should be denied: {r}"
    );
    let r = rpc(&req, "permissions_reload", json!({"api_key": "admin-key"}));
    assert!(
        r["success"].as_bool().unwrap_or(false),
        "admin permissions_reload: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rbac_filters_plan_name_on_queue_add() {
    let toml = r#"
        default_group = "primary"
        [user_groups.primary]
        allowed_plans = ["count", "scan_.*"]
        allowed_devices = [".*"]
    "#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("permissions.toml");
    std::fs::write(&path, toml).unwrap();

    let reg = Registry::new();
    let shutdown = spawn_server_with_perms(reg, path);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // "fly" is not in allowed_plans → denied.
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "fly", "args": []}}),
    );
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "fly should be RBAC-denied for primary: {r}"
    );
    assert!(
        r["msg"].as_str().unwrap_or("").contains("RBAC"),
        "fly denial should mention RBAC: {r}"
    );

    // "count" passes RBAC (may then fail because it's not registered
    // in this test's empty Registry, but that's a different failure).
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": []}}),
    );
    // Either it succeeded (registered + RBAC allowed) or it failed for
    // a non-RBAC reason (plan not registered in this Registry).
    let msg = r["msg"].as_str().unwrap_or("");
    assert!(
        r["success"].as_bool().unwrap_or(false) || !msg.contains("RBAC"),
        "count should not be RBAC-denied: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// -- QS-10: function_execute -----------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn function_execute_returns_task_uid_and_item() {
    let reg = Registry::new();
    let shutdown = spawn_server_with_eval(reg, Arc::new(MockEval));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_env(&req);

    // function_execute with item_type="function".
    let r = rpc(
        &req,
        "function_execute",
        json!({
            "item": {"item_type": "function", "name": "my_func", "args": [1, 2], "kwargs": {}},
            "user": "alice",
            "user_group": "primary",
        }),
    );
    assert_eq!(r["success"], true, "function_execute failed: {r}");
    assert!(
        r["task_uid"].is_string(),
        "function_execute must return task_uid: {r}"
    );
    assert_eq!(
        r["item"]["item_type"], "function",
        "item_type must be function: {r}"
    );
    assert_eq!(
        r["item"]["name"], "my_func",
        "item name must round-trip: {r}"
    );
    assert!(
        r["item"]["item_uid"].is_string(),
        "item must have item_uid: {r}"
    );

    let uid = r["task_uid"].as_str().unwrap().to_string();
    let mut completed = false;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let s = rpc(&req, "task_status", json!({"task_uid": uid}));
        if s["status"] == "completed" || s["status"] == "failed" {
            completed = true;
            break;
        }
    }
    assert!(completed, "function_execute task never completed");

    // Missing item → error.
    let r = rpc(&req, "function_execute", json!({}));
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "missing item should fail: {r}"
    );

    // Wrong item_type → error.
    let r = rpc(
        &req,
        "function_execute",
        json!({"item": {"item_type": "plan", "name": "count"}}),
    );
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "wrong item_type should fail: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn function_execute_without_evaluator_returns_error() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    let r = rpc(
        &req,
        "function_execute",
        json!({"item": {"item_type": "function", "name": "my_func"}}),
    );
    assert!(!r["success"].as_bool().unwrap_or(true), "{r}");
    assert!(
        r["msg"].as_str().unwrap_or("").contains("no Lua evaluator"),
        "expected 'no Lua evaluator' message: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// -- QS-14: user_group-filtered plan listing --------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plans_allowed_filtered_by_caller_group() {
    let toml = r#"
        default_group = "restricted"

        [user_groups.restricted]
        allowed_plans = ["count"]
        allowed_devices = [".*"]

        [user_groups.admin]
        admin = true
        allowed_plans = [".*"]
        allowed_devices = [".*"]

        [api_keys]
        "admin-key" = "admin"
    "#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("permissions.toml");
    std::fs::write(&path, toml).unwrap();

    let mut reg = Registry::new();
    reg.register_plan_count("count");
    reg.register_plan_count("scan"); // add a second plan
    let shutdown = spawn_server_with_perms(reg, path);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // Restricted group sees only "count".
    let r = rpc(&req, "plans_allowed", json!({}));
    let plans = r["plans_allowed"].as_object().expect("must be object");
    assert!(
        plans.contains_key("count"),
        "restricted must see count: {r}"
    );
    assert!(
        !plans.contains_key("scan"),
        "restricted must NOT see scan: {r}"
    );

    // Admin group (all plans) sees both.
    let r = rpc(&req, "plans_allowed", json!({"api_key": "admin-key"}));
    let plans = r["plans_allowed"].as_object().expect("must be object");
    assert!(plans.contains_key("count"), "admin must see count: {r}");
    assert!(plans.contains_key("scan"), "admin must see scan: {r}");

    // Absent user_group param is tolerated (caller group from api_key used).
    let r = rpc(&req, "plans_allowed", json!({"user_group": "some_group"}));
    assert_eq!(
        r["success"], true,
        "absent/unknown user_group must not error: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// QS-14: `devices_allowed` must be group-filtered against the caller's
/// `allowed_devices` (mirroring `plans_allowed`), while `devices_existing`
/// stays the full list.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn devices_allowed_filtered_by_caller_group() {
    let toml = r#"
        default_group = "restricted"

        [user_groups.restricted]
        allowed_plans = [".*"]
        allowed_devices = ["det1"]

        [user_groups.admin]
        admin = true
        allowed_plans = [".*"]
        allowed_devices = [".*"]

        [api_keys]
        "admin-key" = "admin"
    "#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("permissions.toml");
    std::fs::write(&path, toml).unwrap();

    let det1 = SoftDetector::new("det1");
    let det2 = SoftDetector::new("det2");
    let mut reg = Registry::new();
    reg.register_readable("det1", det1 as Arc<dyn ReadableObj>);
    reg.register_readable("det2", det2 as Arc<dyn ReadableObj>);
    let shutdown = spawn_server_with_perms(reg, path);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // Restricted group (allowed_devices = ["det1"]) sees only det1.
    let r = rpc(&req, "devices_allowed", json!({}));
    let devs = r["devices_allowed"].as_object().expect("must be object");
    assert!(devs.contains_key("det1"), "restricted must see det1: {r}");
    assert!(
        !devs.contains_key("det2"),
        "restricted must NOT see det2: {r}"
    );

    // devices_existing is NOT group-filtered — restricted still sees both.
    let r = rpc(&req, "devices_existing", json!({}));
    let devs = r["devices_existing"].as_object().expect("must be object");
    assert!(
        devs.contains_key("det1") && devs.contains_key("det2"),
        "devices_existing must list all devices regardless of group: {r}"
    );

    // Admin group (allowed_devices = [".*"]) sees both.
    let r = rpc(&req, "devices_allowed", json!({"api_key": "admin-key"}));
    let devs = r["devices_allowed"].as_object().expect("must be object");
    assert!(
        devs.contains_key("det1") && devs.contains_key("det2"),
        "admin must see both devices: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// -- QS-03: plans_allowed / devices_allowed rich dict ----------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plans_allowed_returns_rich_dict() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // plans_allowed: dict keyed by plan name.
    let r = rpc(&req, "plans_allowed", json!({}));
    assert_eq!(r["success"], true, "{r}");
    let plans = r["plans_allowed"]
        .as_object()
        .expect("plans_allowed must be object");
    assert!(
        plans.contains_key("count"),
        "plans_allowed must contain 'count': {r}"
    );
    let entry = &plans["count"];
    assert_eq!(entry["name"], "count");
    assert!(
        entry["description"].is_string(),
        "description must be string: {entry}"
    );
    assert!(
        entry["parameters"].is_array(),
        "parameters must be array: {entry}"
    );
    assert_eq!(entry["module"], "bsrs_qs");

    // devices_allowed: dict keyed by device name.
    let r = rpc(&req, "devices_allowed", json!({}));
    let devs = r["devices_allowed"]
        .as_object()
        .expect("devices_allowed must be object");
    assert!(
        devs.contains_key("det1"),
        "devices_allowed must contain 'det1': {r}"
    );
    assert_eq!(devs["det1"]["name"], "det1");

    // plans_existing and devices_existing must also be dicts.
    let r = rpc(&req, "plans_existing", json!({}));
    assert!(
        r["plans_existing"].as_object().is_some(),
        "plans_existing must be object: {r}"
    );
    let r = rpc(&req, "devices_existing", json!({}));
    assert!(
        r["devices_existing"].as_object().is_some(),
        "devices_existing must be object: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// -- QS-07: manager_state transitional values ------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn manager_state_transitional_values_serialise_correctly() {
    use bsrs::qs::EState;
    // Verify wire strings match bluesky MState.value for all EState variants.
    assert_eq!(EState::EnvironmentClosed.as_str(), "environment_closed");
    assert_eq!(EState::Idle.as_str(), "idle");
    assert_eq!(EState::ExecutingQueue.as_str(), "executing_queue");
    assert_eq!(EState::Paused.as_str(), "paused");
    assert_eq!(EState::Aborting.as_str(), "aborting");
    assert_eq!(EState::CreatingEnvironment.as_str(), "creating_environment");
    assert_eq!(EState::ClosingEnvironment.as_str(), "closing_environment");
    assert_eq!(
        EState::DestroyingEnvironment.as_str(),
        "destroying_environment"
    );

    // Verify environment_open leaves the state as "idle" after completion
    // (the creating_environment transition is too fast to observe externally).
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));
    let s = rpc(&req, "status", json!({}));
    assert_eq!(
        s["manager_state"], "idle",
        "state after environment_open should be idle: {s}"
    );

    rpc(&req, "environment_close", json!({}));
    let s = rpc(&req, "status", json!({}));
    assert_eq!(
        s["manager_state"], "environment_closed",
        "state after environment_close should be environment_closed: {s}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// -- QS-11: instruction item_type ------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_stop_instruction_stops_queue_after_current_plan() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));

    // Add: plan A, queue_stop instruction, plan B
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    let ri = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"item_type": "instruction", "name": "queue_stop"}}),
    );
    assert_eq!(ri["success"], true, "instruction add failed: {ri}");
    assert_eq!(
        ri["item"]["item_type"], "instruction",
        "item_type must be instruction: {ri}"
    );
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 2]}}),
    );
    assert_eq!(rpc(&req, "status", json!({}))["items_in_queue"], 3);

    rpc(&req, "queue_start", json!({}));

    let mut done = false;
    for _ in 0..40 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let s = rpc(&req, "status", json!({}));
        if s["manager_state"] == "idle" {
            done = true;
            break;
        }
    }
    assert!(done, "queue did not reach idle");

    // Plan A ran, then instruction stopped the queue; plan B is still pending.
    let s = rpc(&req, "status", json!({}));
    assert_eq!(s["plans_run"], 1, "exactly one plan should have run: {s}");
    assert_eq!(s["items_in_queue"], 1, "plan B should remain in queue: {s}");

    // Instruction should be in history.
    let h = rpc(&req, "history_get", json!({}));
    let hist = h["items"].as_array().unwrap();
    assert!(
        hist.iter()
            .any(|i| i["item_type"] == "instruction" && i["name"] == "queue_stop"),
        "queue_stop instruction should appear in history: {h}"
    );

    // Unknown instruction type → rejected.
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"item_type": "instruction", "name": "not_a_real_instruction"}}),
    );
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "unknown instruction should fail: {r}"
    );

    // Unknown item_type → rejected.
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"item_type": "widget", "name": "count"}}),
    );
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "unknown item_type should fail: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// -- QS-09: positional insertion -------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_item_add_positional_insertion() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // Add A, B, C at "back" (default).
    let ra = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}, "meta": {"label": "A"}}),
    );
    let rb = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 2]}, "meta": {"label": "B"}}),
    );
    let rc = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 3]}, "meta": {"label": "C"}}),
    );
    let uid_a = ra["item"]["item_uid"].as_str().unwrap().to_string();
    let uid_b = rb["item"]["item_uid"].as_str().unwrap().to_string();
    let uid_c = rc["item"]["item_uid"].as_str().unwrap().to_string();
    assert_eq!(rc["qsize"], 3);

    // Insert D at front (pos="front") → D,A,B,C
    let rd = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 4]}, "pos": "front"}),
    );
    assert_eq!(rd["success"], true);
    let uid_d = rd["item"]["item_uid"].as_str().unwrap().to_string();

    // Insert E before B → D,A,E,B,C
    let re_ = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 5]}, "before_uid": uid_b}),
    );
    assert_eq!(re_["success"], true);
    let uid_e = re_["item"]["item_uid"].as_str().unwrap().to_string();

    // Insert F after A → D,A,F,E,B,C
    let rf = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 6]}, "after_uid": uid_a}),
    );
    assert_eq!(rf["success"], true);
    let uid_f = rf["item"]["item_uid"].as_str().unwrap().to_string();

    // Verify order: D,A,F,E,B,C
    let q = rpc(&req, "queue_get", json!({}));
    let items = q["items"].as_array().unwrap();
    assert_eq!(items.len(), 6);
    assert_eq!(items[0]["item_uid"], uid_d);
    assert_eq!(items[1]["item_uid"], uid_a);
    assert_eq!(items[2]["item_uid"], uid_f);
    assert_eq!(items[3]["item_uid"], uid_e);
    assert_eq!(items[4]["item_uid"], uid_b);
    assert_eq!(items[5]["item_uid"], uid_c);

    // pos integer: insert G at integer pos=1 → G inserts before index 1 (A) → D,G,A,F,E,B,C
    let rg = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 7]}, "pos": 1}),
    );
    assert_eq!(rg["success"], true, "{rg}");
    let uid_g = rg["item"]["item_uid"].as_str().unwrap().to_string();
    let q = rpc(&req, "queue_get", json!({}));
    let items = q["items"].as_array().unwrap();
    assert_eq!(items[0]["item_uid"], uid_d);
    assert_eq!(items[1]["item_uid"], uid_g);

    // Mutual exclusion: pos + before_uid → error
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}, "pos": "front", "before_uid": uid_a}),
    );
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "pos+before_uid should fail: {r}"
    );

    // before_uid + after_uid → error
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}, "before_uid": uid_a, "after_uid": uid_b}),
    );
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "before+after should fail: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// QS-09: `queue_item_add_batch` inserts the batch as a contiguous block at the
/// requested position (first item at `pos`, the rest immediately after it,
/// order preserved) — not an unconditional append.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_item_add_batch_inserts_block_at_position() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // Baseline: single item X.
    let rx = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    let uid_x = rx["item"]["item_uid"].as_str().unwrap().to_string();

    // Batch [A, B] at pos="front" → queue becomes [A, B, X].
    let rb = rpc(
        &req,
        "queue_item_add_batch",
        json!({"items": [
            {"name": "count", "args": ["det1", 2]},
            {"name": "count", "args": ["det1", 3]},
        ], "pos": "front"}),
    );
    assert_eq!(rb["success"], true, "{rb}");
    assert_eq!(rb["qsize"], 3, "{rb}");
    let added = rb["items"].as_array().unwrap();
    assert_eq!(added.len(), 2);
    let uid_a = added[0]["item_uid"].as_str().unwrap().to_string();
    let uid_b = added[1]["item_uid"].as_str().unwrap().to_string();
    // results mirror items: both success.
    let results = rb["results"].as_array().unwrap();
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|r| r["success"] == true), "{rb}");

    // Verify contiguous-block order A, B, X.
    let q = rpc(&req, "queue_get", json!({}));
    let items = q["items"].as_array().unwrap();
    assert_eq!(items.len(), 3);
    assert_eq!(items[0]["item_uid"], uid_a, "block first: {q}");
    assert_eq!(items[1]["item_uid"], uid_b, "block second: {q}");
    assert_eq!(items[2]["item_uid"], uid_x, "baseline last: {q}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// QS-09: `queue_item_add_batch` honors `after_uid` for the whole block.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_item_add_batch_after_uid() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // Baseline X, Y → [X, Y].
    let rx = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    let uid_x = rx["item"]["item_uid"].as_str().unwrap().to_string();
    let ry = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 2]}}),
    );
    let uid_y = ry["item"]["item_uid"].as_str().unwrap().to_string();

    // Batch [A, B] after_uid=X → [X, A, B, Y].
    let rb = rpc(
        &req,
        "queue_item_add_batch",
        json!({"items": [
            {"name": "count", "args": ["det1", 3]},
            {"name": "count", "args": ["det1", 4]},
        ], "after_uid": uid_x}),
    );
    assert_eq!(rb["success"], true, "{rb}");
    let added = rb["items"].as_array().unwrap();
    let uid_a = added[0]["item_uid"].as_str().unwrap().to_string();
    let uid_b = added[1]["item_uid"].as_str().unwrap().to_string();

    let q = rpc(&req, "queue_get", json!({}));
    let items = q["items"].as_array().unwrap();
    assert_eq!(items.len(), 4);
    assert_eq!(items[0]["item_uid"], uid_x, "{q}");
    assert_eq!(items[1]["item_uid"], uid_a, "{q}");
    assert_eq!(items[2]["item_uid"], uid_b, "{q}");
    assert_eq!(items[3]["item_uid"], uid_y, "{q}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// QS-09: `queue_item_add_batch` is atomic — if any item is rejected, the whole
/// batch is rejected and nothing is added (ref: `_add_batch_to_queue`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_item_add_batch_atomic_reject_on_unknown_plan() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // Baseline X so we can prove the batch left the queue untouched.
    let rx = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    let uid_x = rx["item"]["item_uid"].as_str().unwrap().to_string();

    // Batch [valid, unknown] → rejected in full, nothing added.
    let rb = rpc(
        &req,
        "queue_item_add_batch",
        json!({"items": [
            {"name": "count", "args": ["det1", 2]},
            {"name": "does_not_exist", "args": []},
        ]}),
    );
    assert_eq!(rb["success"], false, "batch must be rejected: {rb}");
    assert_eq!(rb["qsize"], 1, "queue size unchanged: {rb}");
    let results = rb["results"].as_array().unwrap();
    assert_eq!(results.len(), 2, "results mirror items: {rb}");
    assert_eq!(
        results[0]["success"], true,
        "valid item ok in results: {rb}"
    );
    assert_eq!(results[1]["success"], false, "unknown item failed: {rb}");
    assert!(
        results[1]["msg"]
            .as_str()
            .unwrap_or("")
            .contains("unknown plan"),
        "failure names the plan: {rb}"
    );

    // Queue still holds only the baseline — the valid batch item was NOT added.
    let q = rpc(&req, "queue_get", json!({}));
    let items = q["items"].as_array().unwrap();
    assert_eq!(items.len(), 1, "nothing added on rejection: {q}");
    assert_eq!(items[0]["item_uid"], uid_x, "{q}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// Build a server with `count` and add `n` count items; return (shutdown, req,
/// uids) with the queue = [uids[0], uids[1], ...] in add order.
#[cfg(test)]
async fn move_batch_fixture(n: usize) -> (ServerShutdown, Socket, Vec<String>) {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let mut uids = Vec::with_capacity(n);
    for i in 0..n {
        let r = rpc(
            &req,
            "queue_item_add",
            json!({"item": {"name": "count", "args": ["det1", i]}}),
        );
        uids.push(r["item"]["item_uid"].as_str().unwrap().to_string());
    }
    (shutdown, req, uids)
}

#[cfg(test)]
fn queue_order(req: &Socket) -> Vec<String> {
    let q = rpc(req, "queue_get", json!({}));
    q["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["item_uid"].as_str().unwrap().to_string())
        .collect()
}

/// QS-20: `queue_item_move_batch` moves the batch as a contiguous block to
/// `before_uid`, preserving the `uids` order (reorder default false).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_item_move_batch_before_uid_block() {
    let (shutdown, req, u) = move_batch_fixture(5).await; // [0,1,2,3,4]

    // Move [0, 2] before uid 4 → [1, 3, 0, 2, 4].
    let r = rpc(
        &req,
        "queue_item_move_batch",
        json!({"uids": [u[0], u[2]], "before_uid": u[4]}),
    );
    assert_eq!(r["success"], true, "{r}");
    assert_eq!(
        queue_order(&req),
        vec![
            u[1].clone(),
            u[3].clone(),
            u[0].clone(),
            u[2].clone(),
            u[4].clone()
        ]
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// QS-20: `reorder=false` (default) moves items in `uids` order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_item_move_batch_reorder_false_uses_uids_order() {
    let (shutdown, req, u) = move_batch_fixture(5).await; // [0,1,2,3,4]

    // Move [2, 0] to front, reorder false → block in uids order [2, 0].
    let r = rpc(
        &req,
        "queue_item_move_batch",
        json!({"uids": [u[2], u[0]], "pos_dest": "front"}),
    );
    assert_eq!(r["success"], true, "{r}");
    assert_eq!(
        queue_order(&req),
        vec![
            u[2].clone(),
            u[0].clone(),
            u[1].clone(),
            u[3].clone(),
            u[4].clone()
        ]
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// QS-20: `reorder=true` moves items in their original queue order regardless of
/// the order given in `uids`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_item_move_batch_reorder_true_uses_queue_order() {
    let (shutdown, req, u) = move_batch_fixture(5).await; // [0,1,2,3,4]

    // Move [2, 0] to front, reorder true → sorted by index [0, 2].
    let r = rpc(
        &req,
        "queue_item_move_batch",
        json!({"uids": [u[2], u[0]], "pos_dest": "front", "reorder": true}),
    );
    assert_eq!(r["success"], true, "{r}");
    assert_eq!(
        queue_order(&req),
        vec![
            u[0].clone(),
            u[2].clone(),
            u[1].clone(),
            u[3].clone(),
            u[4].clone()
        ]
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// QS-20: `queue_item_move_batch` is atomic — a destination uid inside the
/// batch, a missing uid, or a duplicate uid rejects the whole move and leaves
/// the queue untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_item_move_batch_rejects_invalid_and_leaves_queue() {
    let (shutdown, req, u) = move_batch_fixture(5).await; // [0,1,2,3,4]
    let original = queue_order(&req);

    // before_uid is a member of the batch → rejected.
    let r = rpc(
        &req,
        "queue_item_move_batch",
        json!({"uids": [u[0], u[1]], "before_uid": u[1]}),
    );
    assert_eq!(r["success"], false, "dest-in-batch must reject: {r}");
    assert_eq!(queue_order(&req), original, "queue unchanged after reject");

    // A uid not in the queue → rejected.
    let r = rpc(
        &req,
        "queue_item_move_batch",
        json!({"uids": [u[0], "nonexistent-uid"], "pos_dest": "front"}),
    );
    assert_eq!(r["success"], false, "missing uid must reject: {r}");
    assert_eq!(queue_order(&req), original, "queue unchanged after reject");

    // Duplicate uid in the batch → rejected.
    let r = rpc(
        &req,
        "queue_item_move_batch",
        json!({"uids": [u[0], u[0]], "pos_dest": "front"}),
    );
    assert_eq!(r["success"], false, "duplicate uid must reject: {r}");
    assert_eq!(queue_order(&req), original, "queue unchanged after reject");

    // No destination specified → rejected.
    let r = rpc(&req, "queue_item_move_batch", json!({"uids": [u[0]]}));
    assert_eq!(r["success"], false, "no destination must reject: {r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// -- lua_eval async RPC -----------------------------------------------------

/// Mock LuaEvaluator: echoes the source as stdout, parses a leading
/// integer from `source` as a sleep delay (ms) before completing.
struct MockEval;

#[async_trait::async_trait]
impl bsrs::qs::LuaEvaluator for MockEval {
    async fn eval_cell(
        &self,
        source: &str,
        _meta: std::collections::HashMap<String, Value>,
    ) -> bsrs::qs::EvalResult {
        let ms: u64 = source
            .split_whitespace()
            .next()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        if ms > 0 {
            tokio::time::sleep(Duration::from_millis(ms)).await;
        }
        if source.contains("BOOM") {
            return bsrs::qs::EvalResult {
                stdout: String::new(),
                return_value: None,
                error: Some("synthetic".into()),
            };
        }
        bsrs::qs::EvalResult {
            stdout: format!("echo: {source}"),
            return_value: Some("nil".into()),
            error: None,
        }
    }

    fn running(&self) -> bool {
        false
    }

    fn interrupt(&self) -> bool {
        false
    }
}

/// Open the environment: a task, like a plan, starts only from idle.
fn open_env(req: &Socket) {
    let r = rpc(req, "environment_open", json!({}));
    assert_eq!(r["success"], true, "{r}");
}

/// Wait until the manager is idle again, for up to 3 s.
async fn until_idle(req: &Socket) {
    for _ in 0..60 {
        if rpc(req, "status", json!({}))["manager_state"] == "idle" {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("the manager never went idle");
}

fn spawn_server_with_eval(reg: Registry, ev: Arc<dyn bsrs::qs::LuaEvaluator>) -> ServerShutdown {
    let server = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address("tcp://127.0.0.1:*")
        .registry(reg)
        .lua_evaluator(ev)
        .build()
        .expect("server build");
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        let _ = server.run_async().await;
    });
    shutdown
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lua_eval_async_returns_task_uid_and_completes() {
    let reg = Registry::new();
    let shutdown = spawn_server_with_eval(reg, Arc::new(MockEval));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_env(&req);

    let r = rpc(&req, "lua_eval", json!({"source": "0"}));
    assert!(r["success"].as_bool().unwrap_or(false), "{r}");
    let uid = r["task_uid"].as_str().expect("task_uid").to_string();

    let mut completed = false;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let s = rpc(&req, "task_status", json!({"task_uid": uid}));
        if s["status"] == "completed" {
            completed = true;
            break;
        }
    }
    assert!(completed, "task_status never reached completed");

    let r = rpc(&req, "task_result", json!({"task_uid": uid}));
    assert_eq!(r["status"], "completed");
    assert_eq!(r["result"]["success"], true);
    assert_eq!(r["result"]["stdout"], "echo: 0");
    assert_eq!(r["result"]["return_value"], "nil");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// Keeps the meta each cell was given.
#[derive(Default)]
struct MetaEval(std::sync::Mutex<Vec<std::collections::HashMap<String, Value>>>);

#[async_trait::async_trait]
impl bsrs::qs::LuaEvaluator for MetaEval {
    async fn eval_cell(
        &self,
        _source: &str,
        meta: std::collections::HashMap<String, Value>,
    ) -> bsrs::qs::EvalResult {
        self.0.lock().unwrap().push(meta);
        bsrs::qs::EvalResult {
            stdout: String::new(),
            return_value: None,
            error: None,
        }
    }

    fn running(&self) -> bool {
        false
    }

    fn interrupt(&self) -> bool {
        false
    }
}

/// `lua_eval`'s `meta` and `function_execute`'s `item.meta` reach the cell
/// as given; one that is not an object is refused, no cell run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn code_requests_hand_their_meta_to_the_cell() {
    let ev = Arc::new(MetaEval::default());
    let shutdown = spawn_server_with_eval(Registry::new(), ev.clone());
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_env(&req);
    let meta = json!({"gate_token": "T-1", "gate_req": "R-1"});

    let r = rpc(&req, "lua_eval", json!({"source": "1", "meta": meta}));
    assert_eq!(r["success"], true, "{r}");
    until_idle(&req).await;
    let r = rpc(&req, "lua_eval", json!({"source": "1"}));
    assert_eq!(r["success"], true, "{r}");
    until_idle(&req).await;
    let item = json!({"item_type": "function", "name": "f", "meta": meta});
    let r = rpc(&req, "function_execute", json!({"item": item}));
    assert_eq!(r["success"], true, "{r}");
    for refused in [
        rpc(&req, "lua_eval", json!({"source": "1", "meta": "T-1"})),
        rpc(
            &req,
            "function_execute",
            json!({"item": {"name": "f", "meta": [1]}}),
        ),
    ] {
        assert_eq!(refused["success"], false, "{refused}");
        assert!(
            refused["msg"].as_str().unwrap().contains("meta"),
            "{refused}"
        );
    }

    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    while ev.0.lock().unwrap().len() < 3 {
        assert!(std::time::Instant::now() < deadline, "cells did not run");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let given: Vec<Value> =
        ev.0.lock()
            .unwrap()
            .iter()
            .map(|m| Value::Object(m.clone().into_iter().collect()))
            .collect();
    assert_eq!(given.len(), 3);
    assert!(given.contains(&meta), "{given:?}");
    assert!(given.contains(&json!({})), "{given:?}");
    assert_eq!(given.iter().filter(|g| **g == meta).count(), 2, "{given:?}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lua_eval_running_state_visible_during_eval() {
    let reg = Registry::new();
    let shutdown = spawn_server_with_eval(reg, Arc::new(MockEval));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_env(&req);

    let r = rpc(&req, "lua_eval", json!({"source": "500"}));
    let uid = r["task_uid"].as_str().unwrap().to_string();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let s = rpc(&req, "task_status", json!({"task_uid": uid}));
    assert_eq!(s["status"], "running", "{s}");
    // A running task's result says nothing of its end.
    let r = rpc(&req, "task_result", json!({"task_uid": uid}));
    assert_eq!(
        (&r["status"], &r["result"]),
        (&json!("running"), &json!({ "task_uid": uid })),
        "{r}"
    );

    let mut completed = false;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let s = rpc(&req, "task_status", json!({"task_uid": uid}));
        if s["status"] == "completed" {
            completed = true;
            break;
        }
    }
    assert!(completed);

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lua_eval_propagates_failure() {
    let reg = Registry::new();
    let shutdown = spawn_server_with_eval(reg, Arc::new(MockEval));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_env(&req);

    let r = rpc(&req, "lua_eval", json!({"source": "0 BOOM"}));
    let uid = r["task_uid"].as_str().unwrap().to_string();
    let mut done = false;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let s = rpc(&req, "task_status", json!({"task_uid": uid}));
        if s["status"] != "running" {
            assert_eq!(s["status"], "failed", "expected failed: {s}");
            let r2 = rpc(&req, "task_result", json!({"task_uid": uid}));
            assert_eq!(r2["result"]["success"], false);
            assert_eq!(r2["result"]["traceback"], "synthetic");
            done = true;
            break;
        }
    }
    assert!(done);

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// While a task runs the manager is `executing_task` and nothing else
/// starts: no item, no queue, no second task, no close, as
/// bluesky-queueserver starts a plan or a task only from idle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_task_holds_the_manager_busy() {
    let mut reg = Registry::new();
    reg.register_readable("det1", SoftDetector::new("det1") as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server_with_eval(reg, Arc::new(MockEval));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_env(&req);

    let r = rpc(&req, "lua_eval", json!({"source": "800"}));
    assert_eq!(r["success"], true, "{r}");
    let s = rpc(&req, "status", json!({}));
    assert_eq!(s["manager_state"], "executing_task", "{s}");
    let count = json!({"item": {"name": "count", "args": [["det1"], 1]}});
    for (method, params) in [
        ("queue_item_execute", count.clone()),
        ("queue_start", json!({})),
        ("lua_eval", json!({"source": "0"})),
        (
            "function_execute",
            json!({"item": {"item_type": "function", "name": "f"}}),
        ),
        ("environment_close", json!({})),
    ] {
        let r = rpc(&req, method, params);
        assert_eq!(r["success"], false, "{method}: {r}");
        assert!(
            r["msg"].as_str().unwrap().contains("executing_task"),
            "{method}: {r}"
        );
    }

    until_idle(&req).await;
    let r = rpc(&req, "queue_item_execute", count);
    assert_eq!(r["success"], true, "{r}");
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lua_eval_rejects_oversize_source() {
    let reg = Registry::new();
    let shutdown = spawn_server_with_eval(reg, Arc::new(MockEval));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    let huge: String = "a".repeat((1 << 20) + 1);
    let r = rpc(&req, "lua_eval", json!({"source": huge}));
    assert!(!r["success"].as_bool().unwrap_or(true), "{r}");
    assert!(
        r["msg"].as_str().unwrap_or("").contains("source too large"),
        "expected 'source too large' message: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

struct PanickingEval;

#[async_trait::async_trait]
impl bsrs::qs::LuaEvaluator for PanickingEval {
    async fn eval_cell(
        &self,
        _source: &str,
        _meta: std::collections::HashMap<String, Value>,
    ) -> bsrs::qs::EvalResult {
        panic!("synthetic eval panic");
    }

    fn running(&self) -> bool {
        false
    }

    fn interrupt(&self) -> bool {
        false
    }
}

// -- kernel_interrupt ---------------------------------------------------------

/// A server whose `lua_eval` runs in the daemon's Lua interpreter.
#[cfg(feature = "host")]
fn spawn_lua_server(reg: Registry) -> ServerShutdown {
    let engine_slot = Arc::new(tokio::sync::Mutex::new(None));
    let ev = Arc::new(bsrs::host::manager_lua::ManagerLuaState::new(
        engine_slot.clone(),
        Arc::new(reg.clone()),
    ));
    let server = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address("tcp://127.0.0.1:*")
        .registry(reg)
        .engine_slot(engine_slot)
        .lua_evaluator(ev)
        .build()
        .expect("server build");
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        let _ = server.run_async().await;
    });
    shutdown
}

/// Poll until `done` holds of the answer to `method`, for up to 5 s.
#[cfg(feature = "host")]
async fn poll(req: &Socket, method: &str, params: Value, done: impl Fn(&Value) -> bool) -> Value {
    let mut last = Value::Null;
    for _ in 0..100 {
        last = rpc(req, method, params.clone());
        if done(&last) {
            return last;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("{method} never answered as expected; last: {last}");
}

#[cfg(feature = "host")]
async fn open_environment(req: &Socket) {
    rpc(req, "environment_open", json!({}));
    poll(req, "status", json!({}), |s| s["manager_state"] == "idle").await;
}

/// Keeps the start document of every run in each environment it opens.
#[cfg(feature = "host")]
struct CatchStarts(Arc<std::sync::Mutex<Vec<Value>>>);

#[cfg(feature = "host")]
#[async_trait::async_trait]
impl bsrs::qs::EnvironmentHook for CatchStarts {
    async fn environment_opened(
        &self,
        re: &Arc<bsrs::engine::RunEngine>,
    ) -> bsrs::core::Result<()> {
        let starts = self.0.clone();
        re.subscribe(Arc::new(move |d: &bsrs::event_model::Document| {
            if let bsrs::event_model::Document::Start(s) = d {
                starts
                    .lock()
                    .unwrap()
                    .push(serde_json::to_value(s).unwrap());
            }
        }));
        Ok(())
    }
}

/// A `lua_eval` cell's `meta` lands in the start document of every run the
/// cell opens, over the wire and through the daemon's interpreter.
#[cfg(feature = "host")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lua_eval_cells_meta_lands_in_each_of_its_runs() {
    let starts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let reg = Registry::new();
    let engine_slot = Arc::new(tokio::sync::Mutex::new(None));
    let ev = Arc::new(bsrs::host::manager_lua::ManagerLuaState::new(
        engine_slot.clone(),
        Arc::new(reg.clone()),
    ));
    let server = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address("tcp://127.0.0.1:*")
        .registry(reg)
        .engine_slot(engine_slot)
        .lua_evaluator(ev)
        .environment_hook(Arc::new(CatchStarts(starts.clone())))
        .build()
        .expect("server build");
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        let _ = server.run_async().await;
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_environment(&req).await;

    let source = r#"
local function one() coroutine.yield(msg.open_run({plan_name = "one"}))
    coroutine.yield(msg.close_run("success")) end
RE:run(plan(one))
RE:run(plan(one))
"#;
    let meta = json!({"gate_token": "T-1", "gate_req": "R-1"});
    let r = rpc(&req, "lua_eval", json!({"source": source, "meta": meta}));
    assert_eq!(r["success"], true, "{r}");
    let uid = r["task_uid"].clone();
    let done = poll(&req, "task_result", json!({"task_uid": uid}), |r| {
        r["status"] == "completed"
    })
    .await;
    assert_eq!(done["result"]["success"], true, "{done}");

    let starts = starts.lock().unwrap().clone();
    assert_eq!(starts.len(), 2, "{starts:?}");
    for s in &starts {
        assert_eq!(
            (&s["gate_token"], &s["gate_req"]),
            (&meta["gate_token"], &meta["gate_req"])
        );
    }
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// `kernel_interrupt` stops the `lua_eval` running in the interpreter, only
/// when asked with `interrupt_task`, and only that one.
#[cfg(feature = "host")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kernel_interrupt_stops_the_running_lua_eval() {
    let shutdown = spawn_lua_server(Registry::new());
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let r = rpc(&req, "kernel_interrupt", json!({"interrupt_task": true}));
    assert_eq!(r["success"], false, "{r}");
    assert!(
        r["msg"]
            .as_str()
            .unwrap()
            .contains("worker environment does not exist"),
        "{r}"
    );
    let r = rpc(&req, "kernel_interrupt", json!({"interrupt_tasks": true}));
    assert!(
        r["msg"].as_str().unwrap().contains("unsupported parameter"),
        "{r}"
    );
    open_environment(&req).await;
    assert_no_running_cell(&req);

    let r = rpc(
        &req,
        "lua_eval",
        json!({"source": "print('looping')\nwhile true do end"}),
    );
    let uid = r["task_uid"].as_str().expect("task_uid").to_owned();
    // Until the cell starts, there is none to refuse for.
    let refused = poll(&req, "kernel_interrupt", json!({}), |r| {
        !r["msg"].as_str().unwrap().contains("no running cell")
    })
    .await;
    assert!(
        refused["msg"]
            .as_str()
            .unwrap()
            .contains("not allowed to interrupt running task"),
        "{refused}"
    );
    let r = rpc(&req, "kernel_interrupt", json!({"interrupt_task": true}));
    assert_eq!(r["success"], true, "{r}");
    let r = poll(&req, "task_result", json!({"task_uid": uid}), |r| {
        r["status"] != "running"
    })
    .await;
    assert_eq!(r["status"], "failed", "{r}");
    assert_eq!(r["result"]["stdout"], "looping", "{r}");
    let tb = r["result"]["traceback"].as_str().unwrap();
    assert!(tb.contains(bsrs::host::manager_lua::INTERRUPTED), "{r}");

    let r = rpc(&req, "lua_eval", json!({"source": "1 + 1"}));
    let uid = r["task_uid"].as_str().unwrap().to_owned();
    let r = poll(&req, "task_result", json!({"task_uid": uid}), |r| {
        r["status"] != "running"
    })
    .await;
    assert_eq!(r["result"]["return_value"], "2", "{r}");
    assert_no_running_cell(&req);
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// Run `source` as a `lua_eval` cell to its end.
#[cfg(feature = "host")]
async fn eval_to_end(req: &Socket, source: &str) -> Value {
    let r = rpc(req, "lua_eval", json!({ "source": source }));
    let uid = r["task_uid"].as_str().expect("task_uid").to_owned();
    poll(req, "task_result", json!({ "task_uid": uid }), |r| {
        r["status"] != "running"
    })
    .await
}

/// `kernel_interrupt` during the cell's own plan aborts the plan, as ^C in
/// bluesky's `RE(...)`, and the cell ends failed there, for `RE:run` and
/// `RE:run_async_with` alike.
#[cfg(feature = "host")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kernel_interrupt_aborts_the_cells_own_plan() {
    let shutdown = spawn_lua_server(Registry::new());
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_environment(&req).await;
    let r = eval_to_end(
        &req,
        "function long_run()
            coroutine.yield(msg.open_run())
            coroutine.yield(msg.sleep(5))
            coroutine.yield(msg.close_run())
        end
        function short_run()
            coroutine.yield(msg.open_run())
            coroutine.yield(msg.close_run())
        end
        function keep_stop(name, doc) if name == 'stop' then stop = doc end end",
    )
    .await;
    assert_eq!(r["status"], "completed", "{r}");

    for run in [
        "RE:run(plan(long_run))",
        "RE:run_async_with(plan(long_run), {subs = {keep_stop}})",
    ] {
        let r = rpc(
            &req,
            "lua_eval",
            json!({ "source": format!("stop = nil; {run}; print('after')") }),
        );
        let uid = r["task_uid"].as_str().expect("task_uid").to_owned();
        poll(&req, "status", json!({}), |s| s["re_state"] == "running").await;
        let asked = std::time::Instant::now();
        let r = rpc(&req, "kernel_interrupt", json!({"interrupt_task": true}));
        assert_eq!(r["success"], true, "{r}");
        let r = poll(&req, "task_result", json!({"task_uid": uid}), |r| {
            r["status"] != "running"
        })
        .await;
        assert!(
            asked.elapsed() < Duration::from_secs(2),
            "{run}: the plan ran on"
        );
        assert_eq!(r["status"], "failed", "{run}: {r}");
        assert_eq!(r["result"]["stdout"], "", "{run}: the cell went on: {r}");
        let tb = r["result"]["traceback"].as_str().unwrap();
        assert!(tb.contains(bsrs::host::manager_lua::INTERRUPTED), "{r}");
        let s = rpc(&req, "status", json!({}));
        assert_eq!(s["re_state"], "idle", "{s}");
        assert_no_running_cell(&req);
    }
    // The run closed as aborted, for the interrupt.
    let r = eval_to_end(&req, "stop").await;
    let stop: Value = serde_json::from_str(r["result"]["return_value"].as_str().unwrap()).unwrap();
    assert_eq!(stop["exit_status"], "abort", "{stop}");
    assert_eq!(
        stop["reason"],
        bsrs::host::manager_lua::INTERRUPTED,
        "{stop}"
    );
    // The abort was the interrupted run's alone.
    let r = eval_to_end(&req, "RE:run(plan(short_run))").await;
    assert!(
        r["result"]["return_value"]
            .as_str()
            .unwrap()
            .contains("exit_status=success"),
        "{r}"
    );
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// `re_pause` pauses a plan a task runs, as bluesky-queueserver's worker
/// pauses whatever plan its RE runs; a deferred pause is pending until the
/// plan's next checkpoint, and the task holds the manager throughout.
#[cfg(feature = "host")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn re_pause_pauses_a_plan_a_task_runs() {
    let shutdown = spawn_lua_server(Registry::new());
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_environment(&req).await;
    let source = "function slow()
            coroutine.yield(msg.open_run())
            coroutine.yield(msg.sleep(0.6))
            for i = 1, 200 do
                coroutine.yield(msg.checkpoint())
                coroutine.yield(msg.sleep(0.02))
            end
            coroutine.yield(msg.close_run())
        end
        RE:run(plan(slow))";
    let r = rpc(&req, "lua_eval", json!({ "source": source }));
    let uid = r["task_uid"].as_str().expect("task_uid").to_owned();
    poll(&req, "status", json!({}), |s| s["re_state"] == "running").await;

    let r = rpc(&req, "re_pause", json!({"option": "deferred"}));
    assert_eq!(r["success"], true, "{r}");
    let s = rpc(&req, "status", json!({}));
    assert_eq!(
        (&s["re_state"], &s["pause_pending"]),
        (&json!("running"), &json!(true)),
        "{s}"
    );
    let s = poll(&req, "status", json!({}), |s| s["re_state"] == "paused").await;
    assert_eq!(s["pause_pending"], false, "{s}");
    assert_eq!(s["manager_state"], "executing_task", "{s}");

    let r = rpc(&req, "re_resume", json!({}));
    assert_eq!(r["success"], true, "{r}");
    poll(&req, "status", json!({}), |s| s["re_state"] == "running").await;
    rpc(&req, "re_abort", json!({}));
    poll(&req, "task_result", json!({"task_uid": uid}), |r| {
        r["status"] != "running"
    })
    .await;
    let s = rpc(&req, "status", json!({}));
    assert_eq!(s["manager_state"], "idle", "{s}");
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// After `environment_close` and `environment_open`, a cell drives the
/// reopened engine, the one status and `re_abort` see, in fresh globals.
#[cfg(feature = "host")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cell_after_a_reopen_drives_the_reopened_engine() {
    let shutdown = spawn_lua_server(Registry::new());
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_environment(&req).await;
    let r = rpc(&req, "lua_eval", json!({"source": "x = 41"}));
    assert_eq!(r["success"], true, "{r}");
    until_idle(&req).await;
    let r = rpc(&req, "environment_close", json!({}));
    assert_eq!(r["success"], true, "{r}");
    poll(&req, "status", json!({}), |s| {
        s["worker_environment_exists"] == false
    })
    .await;
    open_environment(&req).await;

    let source = "function slow()
            coroutine.yield(msg.open_run())
            for i = 1, 200 do
                coroutine.yield(msg.checkpoint())
                coroutine.yield(msg.sleep(0.02))
            end
            coroutine.yield(msg.close_run())
        end
        RE:run(plan(slow))";
    let r = rpc(&req, "lua_eval", json!({ "source": source }));
    let uid = r["task_uid"].as_str().expect("task_uid").to_owned();
    poll(&req, "status", json!({}), |s| s["re_state"] == "running").await;
    let r = rpc(&req, "re_abort", json!({}));
    assert_eq!(r["success"], true, "{r}");
    poll(&req, "task_result", json!({"task_uid": uid}), |r| {
        r["status"] != "running"
    })
    .await;
    until_idle(&req).await;

    let r = rpc(&req, "lua_eval", json!({"source": "x"}));
    let uid = r["task_uid"].as_str().expect("task_uid").to_owned();
    let r = poll(&req, "task_result", json!({"task_uid": uid}), |r| {
        r["status"] == "completed"
    })
    .await;
    assert_eq!(r["result"]["return_value"], "nil", "{r}");
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// With no cell running, an interrupt hits nothing and is refused, asked
/// with `interrupt_task` or not.
#[cfg(feature = "host")]
fn assert_no_running_cell(req: &Socket) {
    for params in [json!({"interrupt_task": true}), json!({})] {
        let r = rpc(req, "kernel_interrupt", params);
        assert_eq!(r["success"], false, "{r}");
        assert!(
            r["msg"].as_str().unwrap().contains("no running cell"),
            "{r}"
        );
    }
}

/// A queue plan is not the interpreter's to interrupt.
#[cfg(feature = "host")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kernel_interrupt_refuses_while_a_plan_runs() {
    use bsrs::core::msg::Msg;
    use bsrs::core::plan::plan_box;
    let mut reg = Registry::new();
    let factory: bsrs::qs::PlanFactory = Arc::new(|_reg, _args| {
        Ok(plan_box(async_stream::stream! {
            loop {
                yield Msg::Sleep(Duration::from_millis(50));
            }
        }))
    });
    reg.register_plan("long_loop", factory);
    let shutdown = spawn_lua_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_environment(&req).await;
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "long_loop", "args": []}}),
    );
    rpc(&req, "queue_start", json!({}));
    poll(&req, "status", json!({}), |s| s["re_state"] == "running").await;

    let r = rpc(&req, "kernel_interrupt", json!({"interrupt_task": true}));
    assert!(
        r["msg"]
            .as_str()
            .unwrap()
            .contains("not allowed to interrupt running plan"),
        "{r}"
    );
    let r = rpc(&req, "kernel_interrupt", json!({"interrupt_plan": true}));
    assert_eq!(r["success"], false, "{r}");
    assert!(
        r["msg"].as_str().unwrap().contains("re_pause or re_abort"),
        "{r}"
    );

    rpc(&req, "re_abort", json!({}));
    poll(&req, "status", json!({}), |s| s["manager_state"] == "idle").await;
    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lua_eval_panic_surfaces_as_failed_task() {
    let reg = Registry::new();
    let shutdown = spawn_server_with_eval(reg, Arc::new(PanickingEval));
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_env(&req);

    let r = rpc(&req, "lua_eval", json!({"source": "anything"}));
    let uid = r["task_uid"].as_str().expect("task_uid").to_string();

    let mut got_failed = false;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let s = rpc(&req, "task_status", json!({"task_uid": uid}));
        if s["status"] == "failed" {
            got_failed = true;
            let r2 = rpc(&req, "task_result", json!({"task_uid": uid}));
            let tb = r2["result"]["traceback"].as_str().unwrap_or("");
            assert!(
                tb.contains("panicked") && tb.contains("synthetic"),
                "traceback should name the panic: {r2}"
            );
            break;
        }
    }
    assert!(
        got_failed,
        "panicking eval task did not surface as failed within 1.5s"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lua_eval_without_evaluator_returns_not_implemented() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    let r = rpc(&req, "lua_eval", json!({"source": "1+1"}));
    assert!(!r["success"].as_bool().unwrap_or(true), "{r}");
    assert!(
        r["msg"].as_str().unwrap_or("").contains("no Lua evaluator"),
        "expected 'no Lua evaluator' message: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rbac_admin_task_result_blocked_for_non_admin() {
    let toml = r#"
        default_group = "viewer"

        [user_groups.viewer]
        read_only = true
        allowed_plans = []
        allowed_devices = []

        [user_groups.boss]
        admin = true
        allowed_plans = [".*"]
        allowed_devices = [".*"]

        [api_keys]
        "boss-key" = "boss"
    "#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("permissions.toml");
    std::fs::write(&path, toml).unwrap();

    let reg = Registry::new();
    let server = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address("tcp://127.0.0.1:*")
        .registry(reg)
        .permissions_path(path)
        .lua_evaluator(Arc::new(MockEval))
        .build()
        .expect("server build");
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        let _ = server.run_async().await;
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let r = rpc(&req, "environment_open", json!({"api_key": "boss-key"}));
    assert_eq!(r["success"], true, "{r}");

    // Admin issues lua_eval, gets a task_uid.
    let r = rpc(
        &req,
        "lua_eval",
        json!({"source": "0", "api_key": "boss-key"}),
    );
    let uid = r["task_uid"].as_str().expect("task_uid").to_string();

    // Viewer (no api_key) tries to poll status — must be denied.
    let r = rpc(&req, "task_status", json!({"task_uid": uid}));
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "viewer should be denied: {r}"
    );

    // Viewer tries task_result — also denied.
    let r = rpc(&req, "task_result", json!({"task_uid": uid}));
    assert!(
        !r["success"].as_bool().unwrap_or(true),
        "viewer task_result should be denied: {r}"
    );

    // Admin can poll fine.
    let r = rpc(
        &req,
        "task_status",
        json!({"task_uid": uid, "api_key": "boss-key"}),
    );
    assert!(
        r["status"].as_str().is_some(),
        "admin task_status should succeed: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// A plan item naming a device outside the group's `allowed_devices` is
/// refused at the gate, before the item runs or is queued.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_may_name_only_allowed_devices() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("permissions.toml");
    std::fs::write(
        &path,
        r#"
        default_group = "user"
        [user_groups.user]
        allowed_plans = [".*"]
        allowed_devices = ["m1"]
    "#,
    )
    .unwrap();
    let mut reg = Registry::new();
    for name in ["m1", "m2"] {
        reg.register_positioner(name, Arc::new(SoftMotor::new(name, Some(0.0))));
    }
    reg.register_plan_mv("mv");
    let shutdown = spawn_server_with_perms(reg, path);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    open_env(&req);

    for method in ["queue_item_execute", "queue_item_add"] {
        let r = rpc(
            &req,
            method,
            json!({"item": {"name": "mv", "args": ["m2", 1.0]}}),
        );
        assert_eq!(r["success"], false, "{method}: {r}");
        assert!(
            r["msg"].as_str().unwrap().contains("\"m2\""),
            "{method}: {r}"
        );
    }
    let q = rpc(&req, "queue_get", json!({}));
    assert_eq!(q["items"], json!([]), "{q}");
    let r = rpc(
        &req,
        "queue_item_execute",
        json!({"item": {"name": "mv", "args": ["m1", 1.0]}}),
    );
    assert_eq!(r["success"], true, "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// `kernel_interrupt` takes the API key as every method does: the gate
/// reads it, and the method never sees it as one of its parameters.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kernel_interrupt_takes_the_api_key() {
    let toml = r#"
        default_group = "viewer"

        [user_groups.viewer]
        read_only = true

        [user_groups.boss]
        admin = true
        allowed_plans = [".*"]
        allowed_devices = [".*"]

        [api_keys]
        "boss-key" = "boss"
    "#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("permissions.toml");
    std::fs::write(&path, toml).unwrap();
    let server = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address("tcp://127.0.0.1:*")
        .registry(Registry::new())
        .permissions_path(path)
        .lua_evaluator(Arc::new(MockEval))
        .build()
        .expect("server build");
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        let _ = server.run_async().await;
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let r = rpc(&req, "environment_open", json!({"api_key": "boss-key"}));
    assert_eq!(r["success"], true, "{r}");

    let r = rpc(&req, "kernel_interrupt", json!({"interrupt_task": true}));
    assert!(r["msg"].as_str().unwrap().contains("not admin"), "{r}");
    let r = rpc(
        &req,
        "kernel_interrupt",
        json!({"interrupt_task": true, "api_key": "boss-key"}),
    );
    assert_eq!(r["success"], false, "{r}");
    assert!(
        r["msg"].as_str().unwrap().contains("no running cell"),
        "{r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// -- QS-12: msgpack encoding -----------------------------------------------

/// Send a raw msgpack request (not via the JSON `rpc` helper) and return raw response bytes.
fn rpc_msgpack_raw(socket: &Socket, method: &str, params: serde_json::Value) -> Vec<u8> {
    let msg = serde_json::json!({"method": method, "params": params});
    let bytes = rmp_serde::to_vec_named(&msg).expect("msgpack encode");
    // First byte must NOT be b'{' so the server routes to the msgpack path.
    assert_ne!(
        bytes.first().copied(),
        Some(b'{'),
        "msgpack-encoded message must not start with 0x7B"
    );
    socket
        .send_timeout(Message::single(bytes), RPC_TIMEOUT)
        .unwrap();
    socket
        .recv_timeout(RPC_TIMEOUT)
        .unwrap()
        .part_slice(0)
        .unwrap()
        .to_vec()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn msgpack_request_receives_msgpack_response() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let sock = req_socket(shutdown.control_endpoint());

    // Send status via msgpack; response must also be msgpack.
    let resp_bytes = rpc_msgpack_raw(&sock, "status", serde_json::json!({}));
    assert_ne!(
        resp_bytes.first().copied(),
        Some(b'{'),
        "response to a msgpack request must be msgpack, not JSON: first byte = {:?}",
        resp_bytes.first()
    );
    let resp_mp: serde_json::Value =
        rmp_serde::from_slice(&resp_bytes).expect("response must be valid msgpack");
    assert_eq!(
        resp_mp["success"], true,
        "msgpack status must succeed: {resp_mp}"
    );
    assert!(
        resp_mp["manager_state"].is_string(),
        "msgpack response must include manager_state: {resp_mp}"
    );

    // JSON request on a separate socket still replies JSON.
    let json_sock = req_socket(shutdown.control_endpoint());
    let json_resp = rpc(&json_sock, "status", serde_json::json!({}));
    assert_eq!(
        json_resp["success"], true,
        "JSON path still works: {json_resp}"
    );

    // Both paths must return the same manager_state.
    assert_eq!(
        resp_mp["manager_state"], json_resp["manager_state"],
        "msgpack and JSON paths must return the same manager_state"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn msgpack_ping_round_trip_returns_success() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;

    let sock = req_socket(shutdown.control_endpoint());

    let resp_bytes = rpc_msgpack_raw(&sock, "ping", serde_json::json!({}));
    assert_ne!(
        resp_bytes.first().copied(),
        Some(b'{'),
        "ping reply must be msgpack"
    );
    let v: serde_json::Value = rmp_serde::from_slice(&resp_bytes).expect("msgpack decode");
    assert_eq!(v["success"], true, "msgpack ping: {v}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// -- QS-23: ZMQ CURVE encryption -------------------------------------------

/// Build a CURVE-enabled REQ socket with a given server public key (Z85).
/// Client key pair can be any valid pair — use generate_zmq_keys() for tests.
fn curve_req_socket(
    control: &str,
    server_public_z85: &str,
    client_pub_z85: &str,
    client_priv_z85: &str,
) -> Socket {
    let client = CurveKeypair {
        public: CurvePublicKey::from_z85(client_pub_z85).unwrap(),
        secret: CurveSecretKey::from_z85(client_priv_z85).unwrap(),
    };
    let server = CurvePublicKey::from_z85(server_public_z85).unwrap();
    let sock = omq::Context::new().blocking_socket(
        SocketType::Req,
        Options::default().curve_client(client, server),
    );
    sock.connect(control).unwrap();
    sock
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn curve_server_enabled_via_builder_key_round_trip() {
    let (server_pub, server_priv) = bsrs::qs::generate_zmq_keys().expect("generate server keypair");
    let (client_pub, client_priv) = bsrs::qs::generate_zmq_keys().expect("generate client keypair");

    let reg = Registry::new();
    // Build server with CURVE via the explicit builder method.
    let server = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address("tcp://127.0.0.1:*")
        .registry(reg)
        .curve_private_key(&server_priv)
        .build()
        .expect("CURVE server build");
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        let _ = server.run_async().await;
    });
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Plain-text connection must NOT work (CURVE server drops unauthenticated frames).
    // We only assert the CURVE path works; testing plaintext rejection is slow (timeout).

    // CURVE-authenticated client round-trip.
    let sock = curve_req_socket(
        shutdown.control_endpoint(),
        &server_pub,
        &client_pub,
        &client_priv,
    );
    let r = rpc(&sock, "ping", json!({}));
    assert_eq!(r["success"], true, "CURVE ping failed: {r}");
    assert!(
        r["manager_state"].is_string(),
        "CURVE ping must return manager_state: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// Register a plan that checkpoints then sleeps forever — pausable at every
/// iteration, never finishes on its own.
fn register_pausable_loop(reg: &mut Registry, name: &str) {
    use bsrs::core::msg::Msg;
    use bsrs::core::plan::plan_box;
    let factory: bsrs::qs::PlanFactory = Arc::new(move |_reg, _args| {
        Ok(plan_box(async_stream::stream! {
            loop {
                yield Msg::Checkpoint;
                yield Msg::Sleep(Duration::from_millis(20));
            }
        }))
    });
    reg.register_plan(name, factory);
}

/// Poll `status` until `pred` holds or ~3s elapse; returns the last status.
async fn poll_status(req: &Socket, pred: impl Fn(&Value) -> bool) -> Value {
    let mut last = json!(null);
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        last = rpc(req, "status", json!({}));
        if pred(&last) {
            break;
        }
    }
    last
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queued_item_carries_the_arguments_it_was_submitted_with() {
    let mut reg = Registry::new();
    register_pausable_loop(&mut reg, "pausable_loop");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // `args` is the positional list and `kwargs` the keyword map, both at
    // the top level and neither nested inside the other: a client reads a
    // queued item by the keys it submitted the item with.
    let added = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"item_type": "plan", "name": "pausable_loop",
                        "args": ["det1"],
                        "kwargs": {"md": {"sample": "Cu foil"}}}}),
    );
    assert_eq!(added["item"]["args"], json!(["det1"]), "{added}");
    assert_eq!(
        added["item"]["kwargs"]["md"]["sample"], "Cu foil",
        "{added}"
    );

    let q = rpc(&req, "queue_get", json!({}));
    assert_eq!(q["items"][0]["args"], json!(["det1"]), "{q}");
    assert_eq!(q["items"][0]["kwargs"]["md"]["sample"], "Cu foil", "{q}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_running_item_is_reported_as_the_item_that_was_queued() {
    let mut reg = Registry::new();
    register_pausable_loop(&mut reg, "pausable_loop");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    rpc(&req, "environment_open", json!({}));

    let added = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"item_type": "plan", "name": "pausable_loop",
                        "args": ["det1"],
                        "kwargs": {"md": {"sample": "Cu foil"}}}}),
    );
    let uid = added["item"]["item_uid"].as_str().unwrap().to_string();
    let q = rpc(&req, "queue_get", json!({}));
    assert_eq!(q["running_item"], Value::Null, "nothing runs yet: {q}");

    // While it runs it is still that item and not a name rebuilt into a
    // stub: the keys it was queued with are all on it, and it is addressed
    // by its own item_uid rather than by the uid of the run it opened.
    rpc(&req, "queue_start", json!({}));
    let s = poll_status(&req, |s| s["manager_state"] == "executing_queue").await;
    assert_eq!(s["running_item_name"], "pausable_loop", "{s}");
    assert_eq!(s["running_item_uid"], uid.as_str(), "{s}");
    let q = rpc(&req, "queue_get", json!({}));
    assert_eq!(q["running_item"]["item_uid"], uid.as_str(), "{q}");
    assert_eq!(q["running_item"]["name"], "pausable_loop", "{q}");
    assert_eq!(q["running_item"]["args"], json!(["det1"]), "{q}");
    assert_eq!(
        q["running_item"]["kwargs"]["md"]["sample"], "Cu foil",
        "{q}"
    );

    // And nothing is left standing in it once the engine is idle again.
    rpc(&req, "re_stop", json!({}));
    let s = poll_status(&req, |s| s["manager_state"] == "idle").await;
    assert_eq!(s["running_item_uid"], Value::Null, "{s}");
    let q = rpc(&req, "queue_get", json!({}));
    assert_eq!(q["running_item"], Value::Null, "{q}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn status_reports_paused_while_engine_paused() {
    let mut reg = Registry::new();
    register_pausable_loop(&mut reg, "pausable_loop");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "pausable_loop", "args": []}}),
    );
    let r = rpc(&req, "status", json!({}));
    assert_eq!(
        r["re_state"], "idle",
        "an open environment, nothing run: {r}"
    );
    rpc(&req, "queue_start", json!({}));
    // The manager's state and the RE's each in its own field, as bluesky
    // reports them.
    let r = poll_status(&req, |s| s["re_state"] == "running").await;
    assert_eq!(
        (&r["manager_state"], &r["re_state"]),
        (&json!("executing_queue"), &json!("running")),
        "{r}"
    );

    // Deferred pause lands at the next Checkpoint; status must surface it.
    let r = rpc(&req, "re_pause", json!({"option": "deferred"}));
    assert_eq!(r["success"], true, "{r}");
    let r = poll_status(&req, |s| s["manager_state"] == "paused").await;
    assert_eq!(r["manager_state"], "paused", "{r}");
    assert_eq!(r["re_state"], "paused", "{r}");
    assert_eq!(
        r["pause_pending"], false,
        "a landed pause is not pending: {r}"
    );

    // Resume → back to executing_queue.
    let r = rpc(&req, "re_resume", json!({}));
    assert_eq!(r["success"], true, "{r}");
    let r = poll_status(&req, |s| s["manager_state"] == "executing_queue").await;
    assert_eq!(r["manager_state"], "executing_queue", "{r}");

    // Immediate pause → paused again; then stop ends the run gracefully.
    rpc(&req, "re_pause", json!({"option": "immediate"}));
    let r = poll_status(&req, |s| s["manager_state"] == "paused").await;
    assert_eq!(r["manager_state"], "paused", "{r}");
    rpc(&req, "re_stop", json!({}));
    let r = poll_status(&req, |s| s["manager_state"] == "idle").await;
    assert_eq!(r["manager_state"], "idle", "{r}");
    assert_eq!(r["re_state"], "idle", "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn re_pause_rejected_when_no_plan_running() {
    let mut reg = Registry::new();
    register_pausable_loop(&mut reg, "pausable_loop");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // Without an environment: distinct error.
    let r = rpc(&req, "re_pause", json!({"option": "immediate"}));
    assert_eq!(r["success"], false, "{r}");

    // With an environment but nothing running: rejected, nothing latches.
    rpc(&req, "environment_open", json!({}));
    let r = rpc(&req, "re_pause", json!({"option": "deferred"}));
    assert_eq!(r["success"], false, "idle engine must reject pause: {r}");
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["pause_pending"], false, "{r}");
    assert_eq!(r["manager_state"], "idle", "{r}");

    // A run started after the rejected pause must execute normally
    // (no stale pause flag from the rejected request).
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "pausable_loop", "args": []}}),
    );
    rpc(&req, "queue_start", json!({}));
    let r = poll_status(&req, |s| s["manager_state"] == "executing_queue").await;
    assert_eq!(r["manager_state"], "executing_queue", "{r}");
    rpc(&req, "re_stop", json!({}));
    let r = poll_status(&req, |s| s["manager_state"] == "idle").await;
    assert_eq!(r["manager_state"], "idle", "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// After an aborted run nothing runs: `re_pause`, `re_abort` and `re_stop`
/// are refused, no pause latches onto the next plan, and the environment
/// closes as from any idle engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_control_after_an_aborted_run_is_refused() {
    let mut reg = Registry::new();
    register_pausable_loop(&mut reg, "pausable_loop");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    rpc(&req, "environment_open", json!({}));

    let r = rpc(&req, "re_abort", json!({}));
    assert_eq!(r["success"], false, "nothing to abort yet: {r}");

    let item = json!({"item": {"name": "pausable_loop", "args": []}});
    rpc(&req, "queue_item_add", item.clone());
    rpc(&req, "queue_start", json!({}));
    poll_status(&req, |s| s["manager_state"] == "executing_queue").await;
    let r = rpc(&req, "re_abort", json!({}));
    assert_eq!(r["success"], true, "{r}");
    let r = poll_status(&req, |s| s["manager_state"] == "idle").await;
    assert_eq!(r["manager_state"], "idle", "{r}");

    for method in ["re_pause", "re_abort", "re_stop"] {
        let r = rpc(&req, method, json!({"option": "immediate"}));
        assert_eq!(r["success"], false, "{method} after the abort: {r}");
        assert!(
            r["msg"].as_str().unwrap().contains("no plan is running"),
            "{r}"
        );
    }
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["pause_pending"], false, "{r}");

    // The next plan runs unpaused, with no pause reported pending.
    rpc(&req, "queue_item_add", item);
    rpc(&req, "queue_start", json!({}));
    let r = poll_status(&req, |s| s["manager_state"] == "executing_queue").await;
    assert_eq!(r["pause_pending"], false, "{r}");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["manager_state"], "executing_queue", "{r}");
    rpc(&req, "re_abort", json!({}));
    poll_status(&req, |s| s["manager_state"] == "idle").await;

    let r = rpc(&req, "environment_close", json!({}));
    assert_eq!(
        r["success"], true,
        "an aborted run leaves the engine idle: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// A paused plan is not paused again, as bluesky-queueserver pauses only a
/// running engine; the refusal leaves it paused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn re_pause_of_a_paused_plan_is_refused() {
    let mut reg = Registry::new();
    register_pausable_loop(&mut reg, "pausable_loop");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    rpc(&req, "environment_open", json!({}));
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "pausable_loop", "args": []}}),
    );
    rpc(&req, "queue_start", json!({}));
    poll_status(&req, |s| s["manager_state"] == "executing_queue").await;
    let r = rpc(&req, "re_pause", json!({"option": "immediate"}));
    assert_eq!(r["success"], true, "{r}");
    poll_status(&req, |s| s["manager_state"] == "paused").await;

    let r = rpc(&req, "re_pause", json!({"option": "immediate"}));
    assert_eq!(r["success"], false, "{r}");
    assert!(r["msg"].as_str().unwrap().contains("already paused"), "{r}");
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["manager_state"], "paused", "{r}");
    assert_eq!(r["pause_pending"], false, "{r}");

    let r = rpc(&req, "re_abort", json!({}));
    assert_eq!(r["success"], true, "a paused plan is aborted: {r}");
    let r = poll_status(&req, |s| s["manager_state"] == "idle").await;
    assert_eq!(r["manager_state"], "idle", "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_autostart_param_is_validated() {
    let reg = Registry::new();
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // Valid forms.
    let r = rpc(&req, "queue_autostart", json!({"enable": true}));
    assert_eq!(r["success"], true, "{r}");
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["queue_autostart_enabled"], true, "{r}");
    let r = rpc(&req, "queue_autostart", json!({"option": "disable"}));
    assert_eq!(r["success"], true, "{r}");
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["queue_autostart_enabled"], false, "{r}");

    // Re-enable, then throw invalid requests at it: each must ERROR and
    // must not silently flip the flag to disabled.
    rpc(&req, "queue_autostart", json!({"enable": true}));
    for bad in [
        json!({}),
        json!({"enable": "true"}),
        json!({"option": "bogus"}),
        json!({"option": 1}),
    ] {
        let r = rpc(&req, "queue_autostart", bad.clone());
        assert_eq!(r["success"], false, "params {bad} must be rejected: {r}");
        let r = rpc(&req, "status", json!({}));
        assert_eq!(
            r["queue_autostart_enabled"], true,
            "invalid request {bad} silently changed the flag: {r}"
        );
    }

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// Register a plan that opens a run and then fails (`Msg::Fail` → run error →
/// exit_status "fail").
fn register_failing_plan(reg: &mut Registry, name: &str) {
    use bsrs::core::msg::Msg;
    use bsrs::core::plan::plan_box;
    let factory: bsrs::qs::PlanFactory = Arc::new(move |_reg, _args| {
        Ok(plan_box(async_stream::stream! {
            yield Msg::OpenRun(Default::default());
            yield Msg::Fail("intentional test failure".into());
        }))
    });
    reg.register_plan(name, factory);
}

/// Register a plan that opens no run (`Msg::Sleep` only → exit_status
/// "no-run"), the shape of a side-effect-only item such as a bare `mv`.
fn register_no_run_plan(reg: &mut Registry, name: &str) {
    use bsrs::core::msg::Msg;
    use bsrs::core::plan::plan_box;
    let factory: bsrs::qs::PlanFactory = Arc::new(move |_reg, _args| {
        Ok(plan_box(async_stream::stream! {
            yield Msg::Sleep(Duration::from_millis(10));
        }))
    });
    reg.register_plan(name, factory);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_continues_past_an_item_that_opened_no_run() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    register_no_run_plan(&mut reg, "no_run_plan");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));
    // A batch is a side-effect item (move the sample in) followed by the
    // scans on it; the mover opens no run and must not end the batch.
    for item in [
        json!({"name": "no_run_plan", "args": []}),
        json!({"name": "count", "args": ["det1", 1]}),
    ] {
        let r = rpc(&req, "queue_item_add", json!({ "item": item }));
        assert_eq!(r["success"], true, "{r}");
    }
    rpc(&req, "queue_start", json!({}));

    let r = poll_status(&req, |s| {
        s["manager_state"] == "idle" && s["items_in_history"] == 2
    })
    .await;
    assert_eq!(r["items_in_queue"], 0, "queue did not drain: {r}");
    assert_eq!(r["items_in_history"], 2, "{r}");

    let hist = rpc(&req, "history_get", json!({}));
    assert_eq!(
        hist["items"][0]["result"]["exit_status"], "no-run",
        "{hist}"
    );
    assert_eq!(
        hist["items"][1]["result"]["exit_status"], "success",
        "{hist}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_stops_when_item_fails_to_build() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));
    // First item builds against an unknown detector (build-time factory
    // error); the second is runnable and must NOT be reached.
    for item in [
        json!({"name": "count", "args": ["no_such_det", 1]}),
        json!({"name": "count", "args": ["det1", 1]}),
    ] {
        let r = rpc(&req, "queue_item_add", json!({ "item": item }));
        assert_eq!(r["success"], true, "{r}");
    }
    rpc(&req, "queue_start", json!({}));

    let r = poll_status(&req, |s| {
        s["manager_state"] == "idle" && s["items_in_history"] == 1
    })
    .await;
    assert_eq!(r["items_in_history"], 1, "{r}");
    assert_eq!(
        r["items_in_queue"], 1,
        "queue must stop before the second item: {r}"
    );
    assert_eq!(r["plans_failed"], 1, "{r}");
    assert_eq!(r["running_item_name"], Value::Null, "{r}");
    let r = rpc(&req, "history_get", json!({}));
    assert_eq!(r["items"][0]["result"]["exit_status"], "fail", "{r}");

    // Same exit must deactivate autostart (ref: manager.py:852): clear the
    // queue, arm autostart, add another unbuildable item.
    rpc(&req, "queue_clear", json!({}));
    rpc(&req, "queue_autostart", json!({"enable": true}));
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["no_such_det", 1]}}),
    );
    let r = poll_status(&req, |s| {
        s["manager_state"] == "idle" && s["items_in_history"] == 2
    })
    .await;
    assert_eq!(r["items_in_history"], 2, "{r}");
    assert_eq!(
        r["queue_autostart_enabled"], false,
        "a build failure must deactivate autostart: {r}"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn env_close_rejected_while_executing_destroy_forces() {
    let mut reg = Registry::new();
    register_pausable_loop(&mut reg, "pausable_loop");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // Destroy with no environment must be rejected without side effects
    // (the pre-open manager state is "environment_closed" and must not
    // move through destroying/closed transitions).
    let r = rpc(&req, "environment_destroy", json!({}));
    assert_eq!(r["success"], false, "{r}");
    let r = rpc(&req, "status", json!({}));
    assert_eq!(
        r["manager_state"], "environment_closed",
        "no-env destroy must not touch state: {r}"
    );

    rpc(&req, "environment_open", json!({}));
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "pausable_loop", "args": []}}),
    );
    rpc(&req, "queue_start", json!({}));
    let r = poll_status(&req, |s| s["manager_state"] == "executing_queue").await;
    assert_eq!(r["manager_state"], "executing_queue", "{r}");

    // Orderly close is rejected while a plan is running (ref: manager.py:2888).
    let r = rpc(&req, "environment_close", json!({}));
    assert_eq!(r["success"], false, "close must be rejected mid-run: {r}");
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["worker_environment_exists"], true, "{r}");
    assert_eq!(r["manager_state"], "executing_queue", "{r}");

    // environment_destroy force-kills the worker and drops the environment.
    let r = rpc(&req, "environment_destroy", json!({}));
    assert_eq!(r["success"], true, "{r}");
    let r = poll_status(&req, |s| s["worker_environment_exists"] == false).await;
    assert_eq!(r["worker_environment_exists"], false, "{r}");

    // With everything idle again, orderly open + close succeed.
    let r = rpc(&req, "environment_open", json!({}));
    assert_eq!(r["success"], true, "{r}");
    let r = rpc(&req, "environment_close", json!({}));
    assert_eq!(r["success"], true, "idle close must succeed: {r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_item_execute_runs_in_background_with_bookkeeping() {
    let mut reg = Registry::new();
    register_pausable_loop(&mut reg, "pausable_loop");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));
    // Loop mode on: an immediately-executed item must NOT be re-queued
    // (ref: manager.py:2751-2753).
    rpc(&req, "queue_mode_set", json!({"mode": {"loop": true}}));

    // The response returns immediately with the item echo, while the
    // plan is still running.
    let r = rpc(
        &req,
        "queue_item_execute",
        json!({"item": {"name": "pausable_loop", "args": []}}),
    );
    assert_eq!(r["success"], true, "{r}");
    assert_eq!(r["item"]["name"], "pausable_loop", "{r}");
    assert!(r["item"]["item_uid"].is_string(), "{r}");

    // The control plane stays responsive while the item executes.
    let r = poll_status(&req, |s| s["manager_state"] == "executing_queue").await;
    assert_eq!(r["manager_state"], "executing_queue", "{r}");
    assert_eq!(r["running_item_name"], "pausable_loop", "{r}");

    // A second immediate execution is rejected while one is running.
    let r = rpc(
        &req,
        "queue_item_execute",
        json!({"item": {"name": "pausable_loop", "args": []}}),
    );
    assert_eq!(r["success"], false, "must reject while executing: {r}");

    // Stop ends the run; the result must be archived with full bookkeeping.
    rpc(&req, "re_stop", json!({}));
    let r = poll_status(&req, |s| {
        s["manager_state"] == "idle" && s["items_in_history"] == 1
    })
    .await;
    assert_eq!(r["items_in_history"], 1, "result must be archived: {r}");
    assert_eq!(r["plans_run"], 1, "{r}");
    assert_eq!(r["items_in_queue"], 0, "loop mode must not re-queue: {r}");

    let r = rpc(&req, "history_get", json!({}));
    assert_eq!(r["items"][0]["name"], "pausable_loop", "{r}");
    assert_eq!(r["items"][0]["result"]["exit_status"], "success", "{r}");
    // The reason is on every archived result, empty for a clean run.
    assert_eq!(r["items"][0]["result"]["reason"], "", "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_item_execute_failure_is_archived() {
    let mut reg = Registry::new();
    register_failing_plan(&mut reg, "failing_plan");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));
    let r = rpc(
        &req,
        "queue_item_execute",
        json!({"item": {"name": "failing_plan", "args": []}}),
    );
    assert_eq!(r["success"], true, "execution start must succeed: {r}");

    let r = poll_status(&req, |s| {
        s["manager_state"] == "idle" && s["items_in_history"] == 1
    })
    .await;
    assert_eq!(r["items_in_history"], 1, "{r}");
    assert_eq!(r["plans_run"], 1, "{r}");
    assert_eq!(r["plans_failed"], 1, "{r}");

    let r = rpc(&req, "history_get", json!({}));
    assert_eq!(r["items"][0]["result"]["exit_status"], "fail", "{r}");
    // Why it failed has to survive into the history, or a client that only
    // speaks the protocol has no way to learn it.
    let reason = r["items"][0]["result"]["reason"].as_str().unwrap_or("");
    assert!(reason.contains("intentional test failure"), "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn autostart_runs_added_items_without_queue_start() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    // Arm autostart and queue an item before the environment exists:
    // nothing may start yet.
    let r = rpc(&req, "queue_autostart", json!({"enable": true}));
    assert_eq!(r["success"], true, "{r}");
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    assert_eq!(r["success"], true, "{r}");
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["items_in_queue"], 1, "no env, must not start: {r}");

    // Opening the environment triggers the pending autostart — no queue_start.
    let r = rpc(&req, "environment_open", json!({}));
    assert_eq!(r["success"], true, "{r}");
    let r = poll_status(&req, |s| {
        s["items_in_history"] == 1 && s["manager_state"] == "idle"
    })
    .await;
    assert_eq!(r["items_in_history"], 1, "item did not run: {r}");
    assert_eq!(r["items_in_queue"], 0, "{r}");
    let hist = rpc(&req, "history_get", json!({}));
    assert_eq!(
        hist["items"][0]["result"]["exit_status"], "success",
        "{hist}"
    );
    assert_eq!(
        r["queue_autostart_enabled"], true,
        "a successful run keeps autostart armed: {r}"
    );

    // Adding another item while idle starts it immediately.
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    let r = poll_status(&req, |s| {
        s["items_in_history"] == 2 && s["manager_state"] == "idle"
    })
    .await;
    assert_eq!(r["items_in_history"], 2, "second item did not run: {r}");
    assert_eq!(r["queue_autostart_enabled"], true, "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn autostart_disabled_by_queue_stop_instruction() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));
    // Load the queue while autostart is off so the layout is deterministic:
    // [count, queue_stop instruction, count].
    for item in [
        json!({"name": "count", "args": ["det1", 1]}),
        json!({"item_type": "instruction", "name": "queue_stop"}),
        json!({"name": "count", "args": ["det1", 1]}),
    ] {
        let r = rpc(&req, "queue_item_add", json!({ "item": item }));
        assert_eq!(r["success"], true, "{r}");
    }

    // Enabling autostart starts the queue; the instruction stops it after
    // the first plan and must deactivate autostart (ref: manager.py:1161).
    rpc(&req, "queue_autostart", json!({"enable": true}));
    let r = poll_status(&req, |s| {
        s["items_in_history"] == 2 && s["manager_state"] == "idle"
    })
    .await;
    assert_eq!(r["items_in_history"], 2, "plan + instruction: {r}");
    assert_eq!(r["items_in_queue"], 1, "third item stays queued: {r}");
    assert_eq!(
        r["queue_autostart_enabled"], false,
        "queue_stop must deactivate autostart: {r}"
    );

    // With autostart off, a new item must not start anything.
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": []}}),
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["manager_state"], "idle", "{r}");
    assert_eq!(r["items_in_queue"], 2, "{r}");
    assert_eq!(r["items_in_history"], 2, "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn autostart_disabled_by_plan_failure() {
    let mut reg = Registry::new();
    reg.register_plan_count("count");
    register_failing_plan(&mut reg, "failing_plan");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));
    rpc(&req, "queue_autostart", json!({"enable": true}));
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "failing_plan", "args": []}}),
    );

    let r = poll_status(&req, |s| {
        s["items_in_history"] == 1 && s["manager_state"] == "idle"
    })
    .await;
    assert_eq!(r["items_in_history"], 1, "failing plan did not run: {r}");
    assert_eq!(r["plans_failed"], 1, "{r}");
    assert_eq!(
        r["queue_autostart_enabled"], false,
        "a failed plan must deactivate autostart (ref: manager.py:852): {r}"
    );

    // With autostart off, a new item must not start anything.
    rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": []}}),
    );
    tokio::time::sleep(Duration::from_millis(400)).await;
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["manager_state"], "idle", "{r}");
    assert_eq!(r["items_in_queue"], 1, "{r}");
    assert_eq!(r["items_in_history"], 1, "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// A server leaked without `shutdown()` — as any panicking test in this
// suite effectively does — must not block the tokio runtime's drop.
// With the rep loop on the blocking pool (pre-fix), runtime shutdown
// waited forever for it and every assertion failure in this suite
// presented as a whole-binary hang; on a plain thread the runtime drop
// returns and the leaked thread dies with the process.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leaked_server_does_not_hang_test_shutdown() {
    let mut reg = Registry::new();
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let r = rpc(&req, "ping", json!({}));
    assert_eq!(r["success"], true, "{r}");
    // Intentionally NO shutdown.shutdown(): the test passes iff the
    // runtime drop after this body returns instead of hanging.
}

// -- environment_hook -------------------------------------------------------

/// Marks every engine it is handed with the number of the open that
/// created it, so `re_metadata` shows whether the engine the hook got is
/// the one that became the environment.
struct MarkingHook {
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl bsrs::qs::EnvironmentHook for MarkingHook {
    async fn environment_opened(
        &self,
        re: &Arc<bsrs::engine::RunEngine>,
    ) -> bsrs::core::Result<()> {
        let n = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
        re.md_replace(
            [("opened_by_hook".to_string(), json!(n))]
                .into_iter()
                .collect(),
        )?;
        Ok(())
    }
}

/// Fails the first open and succeeds after it.
struct FailFirstHook {
    failed: std::sync::atomic::AtomicBool,
}

#[async_trait::async_trait]
impl bsrs::qs::EnvironmentHook for FailFirstHook {
    async fn environment_opened(
        &self,
        _re: &Arc<bsrs::engine::RunEngine>,
    ) -> bsrs::core::Result<()> {
        if self.failed.swap(true, std::sync::atomic::Ordering::SeqCst) {
            Ok(())
        } else {
            Err(bsrs::core::BsrsError::State("synthetic".into()))
        }
    }
}

fn spawn_server_with_env_hook(
    reg: Registry,
    hook: Arc<dyn bsrs::qs::EnvironmentHook>,
) -> ServerShutdown {
    let server = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address("tcp://127.0.0.1:*")
        .registry(reg)
        .environment_hook(hook)
        .build()
        .expect("server build");
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        let _ = server.run_async().await;
    });
    shutdown
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn environment_hook_runs_on_every_open() {
    let shutdown = spawn_server_with_env_hook(
        Registry::new(),
        Arc::new(MarkingHook {
            calls: std::sync::atomic::AtomicUsize::new(0),
        }),
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    let r = rpc(&req, "environment_open", json!({}));
    assert!(r["success"].as_bool().unwrap_or(false), "{r}");
    let md = rpc(&req, "re_metadata", json!({}));
    assert_eq!(md["re_metadata"]["opened_by_hook"], 1, "{md}");

    // The second open gets a new engine, and the hook must run on that
    // one too -- what it installs on the first engine died with it.
    assert!(rpc(&req, "environment_close", json!({}))["success"]
        .as_bool()
        .unwrap_or(false));
    let r = rpc(&req, "environment_open", json!({}));
    assert!(r["success"].as_bool().unwrap_or(false), "{r}");
    let md = rpc(&req, "re_metadata", json!({}));
    assert_eq!(md["re_metadata"]["opened_by_hook"], 2, "{md}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn environment_hook_failure_leaves_environment_closed() {
    let shutdown = spawn_server_with_env_hook(
        Registry::new(),
        Arc::new(FailFirstHook {
            failed: std::sync::atomic::AtomicBool::new(false),
        }),
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    let r = rpc(&req, "environment_open", json!({}));
    assert_eq!(r["success"], false, "{r}");
    assert!(
        r["msg"].as_str().unwrap_or("").contains("synthetic"),
        "the hook's reason reaches the client: {r}"
    );
    let s = rpc(&req, "status", json!({}));
    assert_eq!(s["worker_environment_exists"], false, "{s}");
    assert_eq!(s["manager_state"], "environment_closed", "{s}");

    // The failed open left the slot empty, not poisoned: the next one
    // opens rather than reporting "environment already open".
    let r = rpc(&req, "environment_open", json!({}));
    assert!(r["success"].as_bool().unwrap_or(false), "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// A plan that only waits: it opens no run, so it archives as "no-run" —
/// a finished item, the shape of a side-effect-only `mv`.
fn register_sleeper(reg: &mut Registry, name: &str, ms: u64) {
    use bsrs::core::msg::Msg;
    use bsrs::core::plan::plan_box;
    let factory: bsrs::qs::PlanFactory = Arc::new(move |_reg, _args| {
        Ok(plan_box(async_stream::stream! {
            yield Msg::Sleep(Duration::from_millis(ms));
        }))
    });
    reg.register_plan(name, factory);
}

/// A plan that waits and then fails, so a client has time to act while an
/// item that will NOT complete is running.
fn register_slow_failing_plan(reg: &mut Registry, name: &str, ms: u64) {
    use bsrs::core::msg::Msg;
    use bsrs::core::plan::plan_box;
    let factory: bsrs::qs::PlanFactory = Arc::new(move |_reg, _args| {
        Ok(plan_box(async_stream::stream! {
            yield Msg::OpenRun(Default::default());
            yield Msg::Sleep(Duration::from_millis(ms));
            yield Msg::Fail("intentional test failure".into());
        }))
    });
    reg.register_plan(name, factory);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_armed_queue_starts_when_the_running_item_frees_the_worker() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    register_sleeper(&mut reg, "slow", 1_000);
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));
    let r = rpc(&req, "queue_autostart", json!({"enable": true}));
    assert_eq!(r["success"], true, "{r}");

    // An item run outside the queue (the GUI's Run): it holds the worker
    // and does not touch the queue.
    let r = rpc(
        &req,
        "queue_item_execute",
        json!({"item": {"name": "slow", "args": []}}),
    );
    assert_eq!(r["success"], true, "{r}");
    let r = poll_status(&req, |s| s["manager_state"] == "executing_queue").await;
    assert_eq!(r["manager_state"], "executing_queue", "{r}");

    // Two items added while it runs. Each add attempts a start and is
    // refused -- the manager is not idle -- so they wait.
    for _ in 0..2 {
        let r = rpc(
            &req,
            "queue_item_add",
            json!({"item": {"name": "count", "args": ["det1", 1]}}),
        );
        assert_eq!(r["success"], true, "{r}");
    }
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["items_in_queue"], 2, "an add must not start here: {r}");
    assert_eq!(r["queue_autostart_enabled"], true, "{r}");

    // The running item finishing is what frees the worker, and it is the
    // only event left: nothing else will be requested. The queue must run.
    let r = poll_status(&req, |s| {
        s["manager_state"] == "idle" && s["items_in_queue"] == 0
    })
    .await;
    assert_eq!(
        r["items_in_queue"], 0,
        "the armed queue did not start when the worker came free: {r}"
    );
    assert_eq!(r["plans_run"], 3, "{r}");
    assert_eq!(r["queue_autostart_enabled"], true, "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_item_leaves_the_queue_standing_when_the_worker_frees() {
    let det = SoftDetector::new("det1");
    let mut reg = Registry::new();
    register_slow_failing_plan(&mut reg, "slow_boom", 700);
    reg.register_readable("det1", det as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());

    rpc(&req, "environment_open", json!({}));
    rpc(&req, "queue_autostart", json!({"enable": true}));
    rpc(
        &req,
        "queue_item_execute",
        json!({"item": {"name": "slow_boom", "args": []}}),
    );
    poll_status(&req, |s| s["manager_state"] == "executing_queue").await;
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    assert_eq!(r["success"], true, "{r}");

    // The item failed, which disarms autostart; freeing the worker must
    // not start the queue anyway -- the operator is meant to look first.
    let r = poll_status(&req, |s| s["manager_state"] == "idle").await;
    assert_eq!(r["queue_autostart_enabled"], false, "{r}");
    assert_eq!(r["items_in_queue"], 1, "the queue must still wait: {r}");
    assert_eq!(r["plans_failed"], 1, "{r}");

    // And it stays that way: no later trigger picks it up on its own.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let r = rpc(&req, "status", json!({}));
    assert_eq!(r["items_in_queue"], 1, "{r}");
    assert_eq!(r["manager_state"], "idle", "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

/// Asserts `m` is the next message of the run `seq` tracks: same run id,
/// sequence number one past the last.
fn assert_next_seq(m: &Value, seq: &mut (String, u64)) {
    assert_eq!(m["run_id"], json!(seq.0), "{m}");
    seq.1 += 1;
    assert_eq!(m["seq"], json!(seq.1), "{m}");
}

/// Next `QS_Request` message on `sub`, or `None` after 200 ms.
fn next_request(sub: &Socket) -> Option<Value> {
    let msg = sub.recv_timeout(Duration::from_millis(200)).ok()?;
    assert_eq!(msg.len(), 2, "request message is [topic, json]");
    assert_eq!(
        msg.part_slice(0).unwrap(),
        bsrs::qs::REQUEST_TOPIC.as_bytes()
    );
    Some(serde_json::from_slice(msg.part_slice(1).unwrap()).unwrap())
}

// The request stream carries exactly the requests the RBAC gate admitted,
// each with its outcome, and never a credential. Boundaries: admitted+ok,
// admitted+failed (lock), denied (absent from the stream), with/without key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn request_pub_publishes_admitted_requests_without_credentials() {
    let toml = r#"
        default_group = "viewer"
        [user_groups.viewer]
        read_only = true
        [user_groups.staff]
        allowed_plans = [".*"]
        allowed_devices = [".*"]
        [api_keys]
        "staff-key" = "staff"
        "other-key" = "staff"
    "#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("permissions.toml");
    std::fs::write(&path, toml).unwrap();

    let mut reg = Registry::new();
    reg.register_plan_count("count");
    let server = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address("tcp://127.0.0.1:*")
        .request_address("tcp://127.0.0.1:*")
        .registry(reg)
        .permissions_path(path)
        .build()
        .expect("server build");
    let request_endpoint = server.request_endpoint().expect("bound").to_string();
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        let _ = server.run_async().await;
    });
    let req = req_socket(shutdown.control_endpoint());

    let sub = omq::Context::new().blocking_socket(SocketType::Sub, Options::default());
    sub.subscribe(bsrs::qs::REQUEST_TOPIC.as_bytes()).unwrap();
    sub.connect(request_endpoint.as_str()).unwrap();
    // PUB drops messages until the subscription lands: ping until one
    // arrives, then drain the rest.
    let mut joined = false;
    for _ in 0..25 {
        rpc(&req, "ping", json!({}));
        if next_request(&sub).is_some() {
            joined = true;
            break;
        }
    }
    assert!(joined, "subscriber never received a request message");
    while next_request(&sub).is_some() {}

    // Admitted, with a key: published without the key, fingerprinted.
    let r = rpc(&req, "status", json!({"api_key": "staff-key"}));
    assert_eq!(r["success"], true);
    let m = next_request(&sub).expect("status published");
    // From here on every message must be numbered one past the last.
    let mut seq = (
        m["run_id"].as_str().expect("run_id").to_string(),
        m["seq"].as_u64().expect("seq"),
    );
    assert_eq!(m["method"], "status");
    assert_eq!(m["params"], json!({}));
    assert_eq!(m["user_group"], "staff");
    assert_eq!(m["outcome"], json!({"success": true, "msg": ""}));
    let id = m["api_key_id"].as_str().expect("api_key_id").to_string();
    assert!(
        id.len() == "sha256:".len() + 16 && id.starts_with("sha256:"),
        "{id}"
    );
    assert!(m["time"].as_f64().unwrap() > 0.0);
    assert!(!m.to_string().contains("staff-key"), "{m}");

    // Same key, same id; another key, another id.
    rpc(&req, "ping", json!({"api_key": "staff-key"}));
    let m = next_request(&sub).unwrap();
    assert_next_seq(&m, &mut seq);
    assert_eq!(m["api_key_id"], json!(id));
    rpc(&req, "ping", json!({"api_key": "other-key"}));
    let m = next_request(&sub).unwrap();
    assert_next_seq(&m, &mut seq);
    assert_ne!(m["api_key_id"], json!(id));

    // Denied: the viewer may not add. The next message is the ping after
    // it, numbered without a gap, so the denied request was never
    // published and took no number.
    let r = rpc(&req, "queue_item_add", json!({"item": {"name": "count"}}));
    assert_eq!(r["success"], false, "viewer add must be denied: {r}");
    rpc(&req, "ping", json!({}));
    let m = next_request(&sub).expect("ping after denial");
    assert_next_seq(&m, &mut seq);
    assert_eq!(m["method"], "ping");
    assert_eq!(m["api_key_id"], Value::Null);
    assert_eq!(m["user_group"], "viewer");

    // lock_key is a credential too.
    let r = rpc(
        &req,
        "lock",
        json!({"api_key": "staff-key", "lock_key": "lk-secret", "queue": true}),
    );
    assert_eq!(r["success"], true, "{r}");
    let m = next_request(&sub).expect("lock published");
    assert_next_seq(&m, &mut seq);
    assert_eq!(m["method"], "lock");
    assert_eq!(m["params"], json!({"queue": true}));
    assert!(!m.to_string().contains("lk-secret"), "{m}");

    // Admitted by RBAC, refused by the lock: published with the failure.
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"api_key": "staff-key", "item": {"name": "count"}}),
    );
    assert_eq!(r["success"], false, "{r}");
    let m = next_request(&sub).expect("locked add published");
    assert_next_seq(&m, &mut seq);
    assert_eq!(m["method"], "queue_item_add");
    assert_eq!(m["params"], json!({"item": {"name": "count"}}));
    assert_eq!(m["outcome"]["success"], false);
    assert_eq!(m["outcome"]["msg"], r["msg"]);

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// A group's allowed_methods is enforced on the wire: a listed method runs,
// an unlisted one is refused as a permission failure, and a group without
// a list is not affected.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rbac_allowed_methods_limits_a_group_to_its_list() {
    let toml = r#"
        default_group = "primary"
        [user_groups.primary]
        allowed_plans = [".*"]
        allowed_devices = [".*"]
        [user_groups.gate]
        allowed_plans = [".*"]
        allowed_devices = [".*"]
        allowed_methods = ["status", "queue_get"]
        [api_keys]
        "gate-key" = "gate"
    "#;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("permissions.toml");
    std::fs::write(&path, toml).unwrap();
    let shutdown = spawn_server_with_perms(Registry::new(), path);
    let req = req_socket(shutdown.control_endpoint());

    let r = rpc(&req, "status", json!({"api_key": "gate-key"}));
    assert_eq!(r["success"], true, "{r}");
    let r = rpc(&req, "queue_clear", json!({"api_key": "gate-key"}));
    assert_eq!(r["success"], false, "{r}");
    assert!(
        r["msg"].as_str().unwrap().contains("allowed_methods"),
        "{r}"
    );
    // No key: the default group has no list.
    let r = rpc(&req, "queue_clear", json!({}));
    assert_eq!(r["success"], true, "{r}");

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

// With a CURVE key the request stream is a CURVE server too: a subscriber
// holding the server's public key receives it, a plaintext one does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn request_pub_uses_the_server_curve_key() {
    let (server_pub, server_priv) = bsrs::qs::generate_zmq_keys().unwrap();
    let (client_pub, client_priv) = bsrs::qs::generate_zmq_keys().unwrap();
    let server = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address("tcp://127.0.0.1:*")
        .request_address("tcp://127.0.0.1:*")
        .registry(Registry::new())
        .curve_private_key(&server_priv)
        .build()
        .expect("server build");
    let request_endpoint = server.request_endpoint().expect("bound").to_string();
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        let _ = server.run_async().await;
    });
    let req = curve_req_socket(
        shutdown.control_endpoint(),
        &server_pub,
        &client_pub,
        &client_priv,
    );

    let curve_sub = omq::Context::new().blocking_socket(
        SocketType::Sub,
        Options::default().curve_client(
            CurveKeypair::generate(),
            CurvePublicKey::from_z85(&server_pub).unwrap(),
        ),
    );
    curve_sub
        .subscribe(bsrs::qs::REQUEST_TOPIC.as_bytes())
        .unwrap();
    curve_sub.connect(request_endpoint.as_str()).unwrap();
    let plain_sub = omq::Context::new().blocking_socket(SocketType::Sub, Options::default());
    plain_sub
        .subscribe(bsrs::qs::REQUEST_TOPIC.as_bytes())
        .unwrap();
    plain_sub.connect(request_endpoint.as_str()).unwrap();

    let mut received = false;
    for _ in 0..25 {
        rpc(&req, "ping", json!({}));
        if next_request(&curve_sub).is_some() {
            received = true;
            break;
        }
    }
    assert!(
        received,
        "CURVE subscriber never received a request message"
    );
    // Both subscribers have had as long as the CURVE one needed to join.
    for _ in 0..3 {
        rpc(&req, "ping", json!({}));
    }
    assert!(
        next_request(&plain_sub).is_none(),
        "a plaintext subscriber received the CURVE request stream"
    );

    shutdown.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
}

#[test]
fn request_pub_is_off_by_default() {
    let server = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address("tcp://127.0.0.1:*")
        .registry(Registry::new())
        .build()
        .expect("server build");
    assert_eq!(server.request_endpoint(), None);
}

/// A server whose documents go to a known port, and a subscriber to them
/// that has joined (PUB drops what it sends before the subscription lands).
fn spawn_server_with_documents(reg: Registry) -> (ServerShutdown, Socket) {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let documents = format!("tcp://127.0.0.1:{port}");
    let server = Server::builder()
        .control_address("tcp://127.0.0.1:*")
        .document_address(documents.as_str())
        .registry(reg)
        .build()
        .expect("server build");
    let shutdown = server.shutdown_handle();
    tokio::spawn(async move {
        let _ = server.run_async().await;
    });
    let sub = omq::Context::new().blocking_socket(SocketType::Sub, Options::default());
    sub.subscribe(&b""[..]).unwrap();
    sub.connect(documents.as_str()).unwrap();
    std::thread::sleep(Duration::from_millis(500));
    (shutdown, sub)
}

/// The documents published until the stop, as (name, body).
fn documents_to_stop(sub: &Socket) -> Vec<(String, Value)> {
    let mut docs = Vec::new();
    loop {
        let msg = sub.recv_timeout(RPC_TIMEOUT).expect("a document");
        let msg = msg.part_slice(0).unwrap();
        let mut parts = msg.splitn(3, |&b| b == b' ');
        let (_, name, body) = (parts.next(), parts.next().unwrap(), parts.next().unwrap());
        let name = std::str::from_utf8(name).unwrap().to_owned();
        let body: Value = rmp_serde::from_slice(body).unwrap();
        let stop = name == "stop";
        docs.push((name, body));
        if stop {
            return docs;
        }
    }
}

/// bluesky-queueserver carries a queue item's `meta` into the run: the
/// item as `queue_item_add` takes it keeps it, and its keys land in the
/// RunStart and stay on the history item.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_items_meta_from_queue_item_add_lands_in_its_runstart() {
    let mut reg = Registry::new();
    reg.register_readable("det1", SoftDetector::new("det1") as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let (shutdown, sub) = spawn_server_with_documents(reg);
    let req = req_socket(shutdown.control_endpoint());
    assert_eq!(rpc(&req, "environment_open", json!({}))["success"], true);
    let meta = json!({ "gate_token": "tok-1", "gate_req": "R-7" });
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1], "meta": meta}}),
    );
    assert_eq!(r["success"], true, "{r}");
    assert_eq!(r["item"]["meta"], meta);
    assert_eq!(rpc(&req, "queue_start", json!({}))["success"], true);
    let docs = documents_to_stop(&sub);
    let start = &docs.iter().find(|(n, _)| n == "start").expect("a start").1;
    assert_eq!(start["gate_token"], "tok-1");
    assert_eq!(start["gate_req"], "R-7");
    let mut history = Value::Null;
    for _ in 0..50 {
        history = rpc(&req, "history_get", json!({}));
        if history["items"].as_array().is_some_and(|i| !i.is_empty()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(history["items"][0]["meta"], meta);
    shutdown.shutdown();
}

/// A plan item whose `meta` is not an object is refused on every path that
/// takes one, the queue left as it was, rather than queued to run unmarked;
/// a null `meta` is no meta and is taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_item_whose_meta_is_not_an_object_is_refused() {
    let mut reg = Registry::new();
    reg.register_readable("det1", SoftDetector::new("det1") as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let (shutdown, _sub) = spawn_server_with_documents(reg);
    let req = req_socket(shutdown.control_endpoint());
    assert_eq!(rpc(&req, "environment_open", json!({}))["success"], true);
    let item = |meta: Value| json!({"name": "count", "args": ["det1", 1], "meta": meta});
    let refused = |r: &Value| {
        assert_eq!(r["success"], false, "{r}");
        assert!(r.to_string().contains("item.meta must be an object"), "{r}");
    };

    refused(&rpc(
        &req,
        "queue_item_add",
        json!({"item": item(json!("tok-1"))}),
    ));
    let batch = json!({"items": [item(json!({"gate_token": "tok-1"})), item(json!(["tok-1"]))]});
    let r = rpc(&req, "queue_item_add_batch", batch);
    refused(&r);
    assert_eq!(r["results"][0]["success"], true, "{r}");
    refused(&r["results"][1]);
    refused(&rpc(
        &req,
        "queue_item_execute",
        json!({"item": item(json!(7))}),
    ));
    assert_eq!(rpc(&req, "queue_get", json!({}))["items"], json!([]));

    let r = rpc(&req, "queue_item_add", json!({"item": item(Value::Null)}));
    assert_eq!(r["success"], true, "{r}");
    let uid = r["item"]["item_uid"].clone();
    let mut update = item(json!(false));
    update["item_uid"] = uid;
    refused(&rpc(&req, "queue_item_update", json!({"item": update})));
    let queue = rpc(&req, "queue_get", json!({}));
    assert_eq!(queue["items"].as_array().map(Vec::len), Some(1), "{queue}");
    assert_eq!(queue["items"][0]["meta"], Value::Null, "{queue}");
    assert_eq!(rpc(&req, "status", json!({}))["manager_state"], "idle");
    shutdown.shutdown();
}

/// Every history entry lists the runs its item opened, as bluesky's
/// `result.run_uids` does: a plan its run's uid, an instruction none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn history_names_the_runs_each_item_opened() {
    let mut reg = Registry::new();
    reg.register_readable("det1", SoftDetector::new("det1") as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let (shutdown, sub) = spawn_server_with_documents(reg);
    let req = req_socket(shutdown.control_endpoint());
    assert_eq!(rpc(&req, "environment_open", json!({}))["success"], true);
    for item in [
        json!({"name": "count", "args": ["det1", 1]}),
        json!({"item_type": "instruction", "name": "queue_stop"}),
    ] {
        let r = rpc(&req, "queue_item_add", json!({ "item": item }));
        assert_eq!(r["success"], true, "{r}");
    }
    assert_eq!(rpc(&req, "queue_start", json!({}))["success"], true);
    let docs = documents_to_stop(&sub);
    let start = &docs.iter().find(|(n, _)| n == "start").expect("a start").1;
    let mut history = Value::Null;
    for _ in 0..50 {
        history = rpc(&req, "history_get", json!({}));
        if history["items"].as_array().is_some_and(|i| i.len() == 2) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let items = history["items"].as_array().expect("history items");
    let plan = items
        .iter()
        .find(|i| i["name"] == "count")
        .expect("{history}");
    assert_eq!(plan["result"]["run_uids"], json!([start["uid"]]), "{plan}");
    let stop = items
        .iter()
        .find(|i| i["name"] == "queue_stop")
        .expect("{history}");
    assert_eq!(stop["result"]["run_uids"], json!([]), "{stop}");
    shutdown.shutdown();
}

/// bluesky's `mv(device, target)` item, executed at once, moves the device
/// and is archived as having opened no run; a device that cannot move is
/// refused before anything runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bluesky_mv_item_moves_its_device() {
    let motor = Arc::new(SoftMotor::new("m1", Some(0.0)));
    let mut reg = Registry::new();
    reg.register_positioner("m1", motor.clone());
    reg.register_readable("det1", SoftDetector::new("det1") as Arc<dyn ReadableObj>);
    reg.register_plan_mv("mv");
    let shutdown = spawn_server(reg);
    let req = req_socket(shutdown.control_endpoint());
    assert_eq!(rpc(&req, "environment_open", json!({}))["success"], true);
    let mv = |args: Value| json!({"item": {"item_type": "plan", "name": "mv", "args": args}});

    let r = rpc(&req, "queue_item_execute", mv(json!(["det1", 1.0])));
    assert_eq!(r["success"], false, "{r}");
    assert_eq!(
        r["msg"],
        "plan build failed: mv: det1 is not a movable device"
    );

    let r = rpc(&req, "queue_item_execute", mv(json!(["m1", 0.5])));
    assert_eq!(r["success"], true, "{r}");
    let mut history = Value::Null;
    for _ in 0..50 {
        history = rpc(&req, "history_get", json!({}));
        if history["items"].as_array().is_some_and(|i| !i.is_empty()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let result = &history["items"][0]["result"];
    assert_eq!(result["exit_status"], "no-run", "{history}");
    assert_eq!(result["run_uids"], json!([]), "{history}");
    assert_eq!(motor.locate_dyn().await.unwrap().readback, 0.5);
    shutdown.shutdown();
}

/// bluesky's `count(detectors, num)` item, the detector list first, counts
/// those detectors: the start names them and each reading is an event.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bluesky_count_item_reads_its_detectors() {
    let mut reg = Registry::new();
    reg.register_readable("det1", SoftDetector::new("det1") as Arc<dyn ReadableObj>);
    reg.register_plan_count("count");
    let (shutdown, sub) = spawn_server_with_documents(reg);
    let req = req_socket(shutdown.control_endpoint());
    assert_eq!(rpc(&req, "environment_open", json!({}))["success"], true);
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": [["det1"]], "kwargs": {"num": 2}}}),
    );
    assert_eq!(r["success"], true, "{r}");
    assert_eq!(rpc(&req, "queue_start", json!({}))["success"], true);
    let docs = documents_to_stop(&sub);
    let start = &docs.iter().find(|(n, _)| n == "start").expect("a start").1;
    assert_eq!(start["detectors"], json!(["det1"]));
    assert_eq!(docs.iter().filter(|(n, _)| n == "event").count(), 2);
    shutdown.shutdown();
}

/// The documents of one run, by name.
fn named<'a>(docs: &'a [(String, Value)], name: &str) -> Vec<&'a Value> {
    docs.iter()
        .filter(|(n, _)| n == name)
        .map(|(_, body)| body)
        .collect()
}

/// The first history item, once there is one.
async fn first_history_item(req: &Socket) -> Value {
    for _ in 0..50 {
        let history = rpc(req, "history_get", json!({}));
        if history["items"].as_array().is_some_and(|i| !i.is_empty()) {
            return history["items"][0].clone();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no history item");
}

/// A `scan` item, by keyword as the gate sends it, opens one run: its one
/// descriptor holds the motor and the detector, each point is an event, and
/// the item's meta lands in the start. A meta that is not an object is
/// still refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_scan_item_steps_its_motor_in_one_run() {
    let motor = Arc::new(SoftMotor::new("m1", Some(0.0)));
    let mut reg = Registry::new();
    reg.register_positioner("m1", motor.clone());
    reg.register_readable("det1", SoftDetector::new("det1") as Arc<dyn ReadableObj>);
    reg.register_plan_scan("scan");
    let (shutdown, sub) = spawn_server_with_documents(reg);
    let req = req_socket(shutdown.control_endpoint());
    assert_eq!(rpc(&req, "environment_open", json!({}))["success"], true);
    let kwargs =
        json!({"detectors": ["det1"], "motor": "m1", "start": -1.0, "stop": 1.0, "num": 3});
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "scan", "kwargs": kwargs, "meta": "tok-1"}}),
    );
    assert_eq!(r["success"], false, "{r}");
    assert_eq!(r["msg"], "item.meta must be an object", "{r}");
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "scan", "kwargs": kwargs, "meta": {"gate_token": "tok-1"}}}),
    );
    assert_eq!(r["success"], true, "{r}");
    assert_eq!(rpc(&req, "queue_start", json!({}))["success"], true);

    let docs = documents_to_stop(&sub);
    let start = named(&docs, "start");
    assert_eq!(start.len(), 1, "{docs:?}");
    assert_eq!(start[0]["plan_name"], "scan");
    assert_eq!(start[0]["motors"], json!(["m1"]));
    assert_eq!(start[0]["detectors"], json!(["det1"]));
    assert_eq!(start[0]["gate_token"], "tok-1");
    let descriptors = named(&docs, "descriptor");
    assert_eq!(descriptors.len(), 1, "{docs:?}");
    let objects = descriptors[0]["object_keys"]
        .as_object()
        .expect("object_keys");
    assert!(
        objects.contains_key("m1") && objects.contains_key("det1"),
        "{}",
        descriptors[0]
    );
    let positions: Vec<Value> = named(&docs, "event")
        .iter()
        .map(|e| e["data"]["m1"].clone())
        .collect();
    assert_eq!(positions, [json!(-1.0), json!(0.0), json!(1.0)], "{docs:?}");
    assert_eq!(named(&docs, "stop")[0]["exit_status"], "success");

    let item = first_history_item(&req).await;
    assert_eq!(item["result"]["exit_status"], "success", "{item}");
    assert_eq!(
        item["result"]["run_uids"],
        json!([start[0]["uid"]]),
        "{item}"
    );
    assert_eq!(motor.locate_dyn().await.unwrap().readback, 1.0);
    shutdown.shutdown();
}

/// bluesky's `rel_scan(detectors, motor, start, stop, num=)` item, the bounds
/// positional and `num` by keyword, scans around where the motor is when it
/// runs, in one run, and puts the motor back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rel_scan_item_scans_around_the_motor_and_puts_it_back() {
    let motor = Arc::new(SoftMotor::new("m1", Some(5.0)));
    let mut reg = Registry::new();
    reg.register_positioner("m1", motor.clone());
    reg.register_readable("det1", SoftDetector::new("det1") as Arc<dyn ReadableObj>);
    reg.register_plan_rel_scan("rel_scan");
    let (shutdown, sub) = spawn_server_with_documents(reg);
    let req = req_socket(shutdown.control_endpoint());
    assert_eq!(rpc(&req, "environment_open", json!({}))["success"], true);
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "rel_scan", "args": [["det1"], "m1", -1, 1],
                        "kwargs": {"num": 3}}}),
    );
    assert_eq!(r["success"], true, "{r}");
    assert_eq!(rpc(&req, "queue_start", json!({}))["success"], true);

    let docs = documents_to_stop(&sub);
    assert_eq!(named(&docs, "start").len(), 1, "{docs:?}");
    let descriptors = named(&docs, "descriptor");
    assert_eq!(descriptors.len(), 1, "{docs:?}");
    let objects = descriptors[0]["object_keys"]
        .as_object()
        .expect("object_keys");
    assert!(
        objects.contains_key("m1") && objects.contains_key("det1"),
        "{}",
        descriptors[0]
    );
    let positions: Vec<Value> = named(&docs, "event")
        .iter()
        .map(|e| e["data"]["m1"].clone())
        .collect();
    assert_eq!(positions, [json!(4.0), json!(5.0), json!(6.0)], "{docs:?}");

    let item = first_history_item(&req).await;
    assert_eq!(item["result"]["exit_status"], "success", "{item}");
    assert_eq!(item["result"]["run_uids"].as_array().map(Vec::len), Some(1));
    assert_eq!(motor.locate_dyn().await.unwrap().readback, 5.0);
    shutdown.shutdown();
}

/// `scan` and `rel_scan` export their parameters as `count` does, the motor
/// typed `Movable` so a client can tell it from the numbers beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plans_allowed_types_a_scans_motor_as_movable() {
    let mut reg = Registry::new();
    reg.register_plan_scan("scan");
    reg.register_plan_rel_scan("rel_scan");
    let shutdown = spawn_server(reg);
    let req = req_socket(shutdown.control_endpoint());
    let r = rpc(&req, "plans_allowed", json!({}));
    for plan in ["scan", "rel_scan"] {
        let p = &r["plans_allowed"][plan];
        assert!(
            p["description"].as_str().is_some_and(|d| !d.is_empty()),
            "{r}"
        );
        let params: Vec<(Value, Value, Value)> = p["parameters"]
            .as_array()
            .expect("parameters")
            .iter()
            .map(|x| {
                assert!(
                    x["description"].as_str().is_some_and(|d| !d.is_empty()),
                    "{x}"
                );
                assert!(x.get("default").is_none(), "{plan} requires {x}");
                (
                    x["name"].clone(),
                    x["kind"]["value"].clone(),
                    x["annotation"]["type"].clone(),
                )
            })
            .collect();
        assert_eq!(
            params,
            [
                (json!("detectors"), json!(1), json!("typing.List[Readable]")),
                (json!("motor"), json!(1), json!("Movable")),
                (json!("start"), json!(1), json!("float")),
                (json!("stop"), json!(1), json!("float")),
                (json!("num"), json!(1), json!("int")),
            ],
            "{plan}: {r}"
        );
    }
    shutdown.shutdown();
}

/// A batch whose uids hold something that is not a uid is refused whole,
/// not run on the rest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_with_a_non_uid_is_refused() {
    let mut reg = Registry::new();
    reg.register_plan_count("count");
    let shutdown = spawn_server(reg);
    tokio::time::sleep(Duration::from_millis(300)).await;
    let req = req_socket(shutdown.control_endpoint());
    let r = rpc(
        &req,
        "queue_item_add",
        json!({"item": {"name": "count", "args": ["det1", 1]}}),
    );
    let uid = r["item"]["item_uid"].clone();
    for method in ["queue_item_remove_batch", "queue_item_move_batch"] {
        let r = rpc(&req, method, json!({"uids": [uid, 5], "pos_dest": "front"}));
        assert_eq!(r["success"], false, "{method}: {r}");
    }
    assert_eq!(
        rpc(&req, "queue_get", json!({}))["items"][0]["item_uid"],
        uid
    );
    shutdown.shutdown();
}
