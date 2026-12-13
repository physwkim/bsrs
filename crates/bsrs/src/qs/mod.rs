//! bsrs-qs — queueserver-compatible 0MQ JSON-RPC daemon (feature `qs`).
//!
//! Exposes the bluesky-queueserver external API (the JSON-RPC methods that
//! `qserver` CLI / `bluesky-httpserver` use) over a 0MQ REP socket. Internally
//! drives [`crate::engine::RunEngine`] for plan execution.
//!
//! This is a **standalone replacement for the queueserver manager+worker pair**
//! when you want a pure-Rust orchestration stack. Operations clients (qserver
//! CLI, web UI) connect at the same port 60615 and speak the same protocol.
//! The default bind is loopback only; pass a wildcard address to expose it.
//!
//! ## What's implemented (39 / 50 methods)
//!
//! - 0MQ REP server (control plane).
//! - Plan queue with history (FIFO + archived completed items).
//! - State machine: `idle / executing_queue / paused / aborting`.
//! - Plan / device registry — Rust-native, no Python.
//! - Document broadcast via bsrs-callbacks `ZmqDocumentSink` (separate
//!   PUB socket).
//! - Opt-in request stream ([`ServerBuilder::request_address`]): every
//!   request the RBAC gate admits, credentials removed, with its outcome.
//! - All queue ops: add / add_batch / update / get / remove /
//!   remove_batch / move / move_batch / execute / clear /
//!   start / stop / stop_cancel / autostart / mode_set
//! - History: history_get / history_clear
//! - Environment: open / close / destroy / update
//! - RE control: pause / resume / abort / halt / stop / runs / metadata
//! - Listings: plans_allowed / plans_existing / devices_allowed /
//!   devices_existing
//! - Lock manager: lock / lock_info / unlock (subsystem-aware key check)
//! - status response includes the full bluesky shape
//!   (`re_state`, `worker_environment_*`, `queue_*_uid`, `lock_info_uid`,
//!   etc.)
//!
//! ## RBAC (opt-in)
//!
//! Without a `permissions.toml`, bsrs-qs runs *permissive* — every
//! method is allowed for every caller. Pass
//! [`ServerBuilder::permissions_path`] (or `bsrs qs-manager
//! --permissions <PATH>`) to enforce per-group ACLs:
//!
//! - `Info` methods (`ping`, `status`, `*_get`, listings) — always allowed.
//! - `QueueAdd` methods — `params.item.name` is matched against the
//!   group's `allowed_plans` regex set.
//! - `QueueMutate` (queue / RE / environment writes) — denied for
//!   `read_only` groups.
//! - `Admin` (`permissions_*`, `manager_kill`, ...) — only for
//!   `admin = true` groups.
//!
//! - A group's optional `allowed_methods` narrows it to the methods
//!   listed; the rules above still apply to those.
//!
//! Callers identify themselves by `params.api_key`; without one, the
//! caller resolves to `default_group`.
//!
//! ## What returns NOT_IMPLEMENTED (registered, but stub-only)
//!
//! These methods are declared in the dispatch table so clients see a
//! defined error code instead of `METHOD_NOT_FOUND`. They are
//! bluesky-queueserver-specific and don't translate to bsrs's
//! single-binary, no-IPython model:
//!
//! - `permissions_set`
//! - `script_upload`, `function_execute`
//! - `kernel_interrupt`
//! - `manager_stop`, `manager_kill`
//!
//! ## Example
//!
//! ```ignore
//! use crate::qs::{Server, Registry};
//! use crate::backends::soft::SoftDetector;
//! use std::sync::Arc;
//!
//! # async fn run() -> crate::core::error::Result<()> {
//! let det = SoftDetector::new("det1");
//! let mut reg = Registry::new();
//! reg.register_readable("det1", det as Arc<dyn crate::core::msg::ReadableObj>);
//! reg.register_plan_count("count");
//!
//! let server = Server::builder()
//!     .control_address("tcp://127.0.0.1:60615")
//!     .document_address("tcp://127.0.0.1:60625")
//!     .registry(reg)
//!     .build()?;
//! server.run_async().await?;
//! # Ok(())
//! # }
//! ```

#![deny(missing_docs)]

mod curve;
mod dispatch;
mod env_hook;
mod lua_eval;
mod methods;
#[cfg(feature = "metrics")]
mod metrics;
pub mod permissions;
mod queue;
mod registry;
mod request_pub;
mod server;
mod state;
mod task_slot;
mod tasks;
mod transport;

pub use curve::{curve_supported, generate_zmq_keys};
pub use env_hook::EnvironmentHook;
pub use lua_eval::LuaEvaluator;
pub use methods::QsRequest;
pub use permissions::{MethodClass, Permissions};
pub use queue::{PlanQueue, QueuedItem};
pub use registry::{LuaExposedEntry, ParamKind, ParamSpec, PlanFactory, PlanMeta, Registry};
pub use request_pub::REQUEST_TOPIC;
pub use server::{Server, ServerBuilder, ServerShutdown};
pub use state::{EState, EngineState, LockInfo};
pub use tasks::{EvalResult, TaskTracker};
