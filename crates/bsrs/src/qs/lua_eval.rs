//! `LuaEvaluator` trait — abstract async hook for the `lua_eval` RPC.
//!
//! The `qs` module itself doesn't depend on `mlua`. Instead it
//! accepts a caller-supplied evaluator at server-build time. The
//! `bsrs` binary (which already embeds `mlua` for the local REPL)
//! implements the trait by sharing one mlua state across the daemon
//! — see `bin/bsrs/manager.rs` for the wiring.
//!
//! Without an evaluator wired up, the `lua_eval` RPC returns
//! `NOT_IMPLEMENTED`. With one wired, the RPC spawns a task and
//! returns immediately with a `task_uid` the client polls.

use std::collections::HashMap;

use crate::qs::tasks::EvalResult;
use async_trait::async_trait;
use serde_json::Value;

/// Abstract evaluator. Implementations may share state across
/// invocations (recommended) or build a fresh interpreter per call.
#[async_trait]
pub trait LuaEvaluator: Send + Sync {
    /// Evaluate `source` and return the captured outcome. This must
    /// not panic on bad input — Lua syntax / runtime errors should
    /// surface via `EvalResult.error`. Every run the cell starts carries
    /// `meta` in its start document, as a plan item's `meta` does, over
    /// any md the cell gives that run itself.
    async fn eval_cell(&self, source: &str, meta: HashMap<String, Value>) -> EvalResult;

    /// [`eval_cell`](Self::eval_cell) with no run metadata.
    async fn eval(&self, source: &str) -> EvalResult {
        self.eval_cell(source, HashMap::new()).await
    }

    /// Whether an eval is running in the interpreter now; one waiting for
    /// it is not.
    fn running(&self) -> bool;

    /// Interrupt the eval running now, as ^C interrupts a kernel's cell: it
    /// ends with an error, whatever it does after. An eval waiting for the
    /// interpreter is not touched. Returns whether one was running.
    fn interrupt(&self) -> bool;
}
