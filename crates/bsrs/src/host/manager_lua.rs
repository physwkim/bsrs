//! Daemon-side Lua bridge — pre-populates an mlua state with the
//! registry's devices and a `RE` global pointing at the daemon's
//! engine, then implements [`crate::qs::LuaEvaluator`] so the
//! `lua_eval` RPC can drive it.
//!
//! ## Concurrency
//!
//! One mlua state, shared across all RPC calls (single beamline =
//! single operator pattern). Acquired through a `tokio::sync::Mutex`
//! so concurrent `lua_eval` requests serialize. Plan execution
//! (`RE:run`) runs the engine on the same tokio runtime; the REP
//! socket loop is *not* blocked because `lua_eval` itself returns a
//! task_uid immediately.
//!
//! ## Lifecycle
//!
//! Each eval runs in a Lua state built for the engine `engine_slot` holds
//! then; with no engine open, the eval fails with a clear message. Globals
//! survive across evals on one engine. An environment reopened with
//! another engine gets a fresh state, as bluesky-queueserver's
//! `environment_open` starts a fresh worker (manager.py
//! `_start_re_worker_task`).
//!
//! ## Aborting in-flight evals
//!
//! - **Plans** (`RE:run(...)` from Lua): use the `re_abort` JSON-RPC.
//!   Goes through `bsrs qs re abort` from another terminal. The
//!   engine's abort flag propagates through the `bsrs_runtime`
//!   `block_on` inside Lua at the next checkpoint; the lua_eval task
//!   then transitions to `completed` with `exit_status` other than
//!   `success`. Verified by
//!   `re_abort_cancels_in_flight_lua_eval_plan` in
//!   `crates/bsrs/tests/cli_round_trip.rs`.
//! - **The cell** (`while true do ... end`, or its own `RE:run`): the
//!   `kernel_interrupt` JSON-RPC. A hook checked every
//!   [`INTERRUPT_CHECK`] instructions raises [`INTERRUPTED`] in the eval
//!   running when it was asked, and `RE:run` aborts the plan it drives
//!   and raises it once the run ends, so the task fails with that
//!   error. Code blocked in another Rust call (a motor move) sees it
//!   only once the call returns.

use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};

use crate::engine::RunEngine;
use crate::qs::{EvalResult, LuaEvaluator, Registry};
use async_trait::async_trait;
use mlua::Lua;
use serde_json::Value;

use tokio::sync::Mutex as TMutex;

use crate::host::lua_env::{build_lua, LuaDevice};

/// Daemon-side Lua bridge.
pub struct ManagerLuaState {
    /// Built on the first eval against an engine. Held behind a
    /// `std::sync::Mutex` (not tokio's) so we can move the `Arc` into a
    /// `spawn_blocking` task — eval is sync work and often calls back
    /// into `bsrs_runtime().block_on(...)`, which deadlocks / panics
    /// from a tokio async context.
    lua: Arc<StdMutex<Option<EngineLua>>>,
    /// Engine slot — populated by `environment_open`.
    engine_slot: Arc<TMutex<Option<Arc<RunEngine>>>>,
    /// Read-only registry view; devices published as Lua globals.
    registry: Arc<Registry>,
    interrupt: Arc<Interrupt>,
}

/// How often, in Lua instructions, the interpreter checks for an interrupt.
pub const INTERRUPT_CHECK: u32 = 10_000;

/// The error an interrupted eval ends with.
pub const INTERRUPTED: &str = "interrupted by kernel_interrupt";

/// Where the interpreter's cell stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CellState {
    Idle,
    Running,
    Interrupted,
}

/// The interpreter's cell, as an interrupt sees it. Only the eval holding
/// the interpreter enters and leaves, so an interrupt reaches the cell
/// running when it was asked and no later one. Interrupting and leaving
/// are one lock apart: an interrupt either finds the cell, which then ends
/// failed whatever it does after, or finds none. A watch, so `RE:run` can
/// wait for the interrupt while it drives a plan.
pub(crate) struct Interrupt {
    cell: tokio::sync::watch::Sender<CellState>,
}

impl Default for Interrupt {
    fn default() -> Self {
        Self {
            cell: tokio::sync::watch::Sender::new(CellState::Idle),
        }
    }
}

impl Interrupt {
    /// The interrupt installed in `lua`; none outside a daemon cell.
    pub(crate) fn of(lua: &Lua) -> Option<Arc<Interrupt>> {
        lua.app_data_ref::<Arc<Interrupt>>().map(|i| Arc::clone(&i))
    }

    /// Mark a cell running until the guard leaves or drops.
    fn enter(self: &Arc<Self>) -> Running {
        self.cell.send_replace(CellState::Running);
        Running(self.clone())
    }

    /// Interrupt the running cell; whether there was one.
    fn interrupt(&self) -> bool {
        let mut found = false;
        self.cell.send_if_modified(|cell| {
            found = *cell != CellState::Idle;
            let modified = *cell == CellState::Running;
            if modified {
                *cell = CellState::Interrupted;
            }
            modified
        });
        found
    }

    /// Whether the running cell is interrupted.
    pub(crate) fn hit(&self) -> bool {
        *self.cell.borrow() == CellState::Interrupted
    }

    /// Wait until the running cell is interrupted.
    pub(crate) async fn interrupted(&self) {
        // The sender is `self`, so the wait ends only at an interrupt.
        let _ = self
            .cell
            .subscribe()
            .wait_for(|cell| *cell == CellState::Interrupted)
            .await;
    }

    fn running(&self) -> bool {
        *self.cell.borrow() != CellState::Idle
    }
}

/// The run metadata of the cell holding the interpreter, set for each
/// eval, so one cell's never reaches another's runs.
pub(crate) struct CellMeta(HashMap<String, Value>);

impl CellMeta {
    /// `md` with the running cell's metadata over it; `md` alone outside a
    /// daemon cell.
    pub(crate) fn over(lua: &Lua, mut md: HashMap<String, Value>) -> HashMap<String, Value> {
        if let Some(cell) = lua.app_data_ref::<CellMeta>() {
            md.extend(cell.0.iter().map(|(k, v)| (k.clone(), v.clone())));
        }
        md
    }
}

/// A cell holding the interpreter.
struct Running(Arc<Interrupt>);

impl Running {
    /// End the cell; whether it was interrupted.
    fn leave(&self) -> bool {
        self.0.cell.send_replace(CellState::Idle) == CellState::Interrupted
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.leave();
    }
}

/// A Lua state and the engine its `RE` is.
struct EngineLua {
    re: Arc<RunEngine>,
    lua: Lua,
}

impl ManagerLuaState {
    /// Build a state bound to the given engine slot + registry.
    /// Building does no I/O; the actual mlua state is constructed on
    /// the first `eval()` call (when the engine is guaranteed open).
    pub fn new(engine_slot: Arc<TMutex<Option<Arc<RunEngine>>>>, registry: Arc<Registry>) -> Self {
        Self {
            lua: Arc::new(StdMutex::new(None)),
            engine_slot,
            registry,
            interrupt: Arc::default(),
        }
    }

    /// Run `f` on the Lua state cells run in, for reading it (completion,
    /// introspection). `None` with no environment open, or while a cell
    /// holds the state.
    pub fn with_lua<R>(&self, f: impl FnOnce(&Lua) -> R) -> Option<R> {
        let re = self.engine_slot.try_lock().ok()?.clone()?;
        let mut g = match self.lua.try_lock() {
            Ok(g) => g,
            Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
            Err(std::sync::TryLockError::WouldBlock) => return None,
        };
        let lua = Self::state_on(&mut g, re, &self.registry, &self.interrupt).ok()?;
        Some(f(lua))
    }

    /// The state whose `RE` is `re`: the one held if it was built for `re`,
    /// else a fresh one in its place.
    fn state_on<'a>(
        held: &'a mut Option<EngineLua>,
        re: Arc<RunEngine>,
        registry: &Registry,
        interrupt: &Arc<Interrupt>,
    ) -> mlua::Result<&'a Lua> {
        let state = match held.take() {
            Some(state) if Arc::ptr_eq(&state.re, &re) => state,
            _ => EngineLua {
                lua: Self::build_state(re.clone(), registry, interrupt.clone())?,
                re,
            },
        };
        Ok(&held.insert(state).lua)
    }

    fn build_state(
        re: Arc<RunEngine>,
        registry: &Registry,
        interrupt: Arc<Interrupt>,
    ) -> mlua::Result<Lua> {
        let lua = build_shared_lua(re, registry)?;
        lua.set_app_data(interrupt.clone());
        // Global, so coroutines the eval starts check it too.
        lua.set_global_hook(
            mlua::HookTriggers::new().every_nth_instruction(INTERRUPT_CHECK),
            move |_, _| {
                if interrupt.hit() {
                    Err(mlua::Error::runtime(INTERRUPTED))
                } else {
                    Ok(mlua::VmState::Continue)
                }
            },
        )?;
        Ok(lua)
    }
}

/// Build an mlua state bound to `re` (via [`build_lua`]) with every device in
/// `registry` published as a Lua global under its declared name: the state
/// [`ManagerLuaState`] runs every cell in, the console prompt's included.
pub fn build_shared_lua(re: Arc<RunEngine>, registry: &Registry) -> mlua::Result<Lua> {
    let lua = build_lua(re)?;
    // Publish each registered device as a Lua global with its
    // declared name. Walk the role tables; a device that appears
    // under multiple roles (motor: readable + movable) carries
    // both.
    // Union of every #[lua_methods] name in this state. LuaDevice's
    // shared `__index` fallback consults it so only real lua-exposed
    // method names produce a dispatch wrapper (anything else stays
    // nil); the wrapper then resolves the concrete entry from its
    // call-time receiver.
    let exposed = lua.create_table()?;
    for name in registry.device_names() {
        let dev = LuaDevice {
            name: name.clone(),
            readable: registry.readable(&name).cloned(),
            movable: registry.movable(&name).cloned(),
            locatable: registry.locatable(&name).cloned(),
            stoppable: registry.stoppable(&name).cloned(),
            triggerable: registry.triggerable(&name).cloned(),
            stageable: registry.stageable(&name).cloned(),
            monitorable: registry.monitorable(&name).cloned(),
            flyable: registry.flyable(&name).cloned(),
            preparable: registry.preparable(&name).cloned(),
            configurable: registry.configurable(&name).cloned(),
            collectable: registry.collectable(&name).cloned(),
            pausable: registry.pausable(&name).cloned(),
            // #[lua_methods] resolve via LuaDevice's __index fallback,
            // so the device stays a plain userdata and works directly
            // as a scan()/mv()/... argument.
            lua_methods: registry.lua_exposed(&name).cloned(),
        };
        if let Some(entry) = &dev.lua_methods {
            for m in entry.methods {
                exposed.set(m.name, true)?;
            }
        }
        lua.globals().set(name.as_str(), dev)?;
    }
    lua.set_named_registry_value(crate::host::lua_env::LUA_EXPOSED_METHODS_KEY, exposed)?;
    Ok(lua)
}

/// Acquire a poison-resistant lock on the shared Lua state. If a
/// prior `eval()` panicked while holding the mutex (e.g. an mlua
/// bug), the standard `lock().unwrap()` would propagate the panic
/// to every subsequent caller. Recover via `into_inner()` — Lua's
/// internal state is robust enough to keep using even after a
/// caller-side panic, and the alternative (denying all future
/// evals) is worse for an attached debug session.
fn lock_recover<T>(m: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(poisoned) => {
            tracing::warn!("lua_eval: shared Lua state mutex was poisoned; recovering");
            poisoned.into_inner()
        }
    }
}

#[async_trait]
impl LuaEvaluator for ManagerLuaState {
    async fn eval_cell(&self, source: &str, meta: HashMap<String, Value>) -> EvalResult {
        let Some(re) = self.engine_slot.lock().await.clone() else {
            return EvalResult {
                stdout: String::new(),
                return_value: None,
                error: Some(
                    "lua_eval: environment not open. Call \
                     environment_open first."
                        .into(),
                ),
            };
        };

        // Run the sync eval on a blocking thread. Lua callbacks may
        // call `bsrs_runtime().block_on(...)` (RE:run, motor:set,
        // etc.) which would deadlock if executed on a tokio worker.
        let lua = self.lua.clone();
        let registry = self.registry.clone();
        let interrupt = self.interrupt.clone();
        let src = source.to_string();
        tokio::task::spawn_blocking(move || {
            let mut g = lock_recover(&lua);
            let lua_ref = match Self::state_on(&mut g, re, &registry, &interrupt) {
                Ok(l) => l,
                Err(e) => {
                    return EvalResult {
                        stdout: String::new(),
                        return_value: None,
                        error: Some(format!("lua_eval: build state: {e}")),
                    };
                }
            };
            let running = interrupt.enter();
            lua_ref.set_app_data(CellMeta(meta));
            let r = eval_in(lua_ref, &src);
            lua_ref.remove_app_data::<CellMeta>();
            if running.leave() {
                interrupted(r)
            } else {
                r
            }
        })
        .await
        .unwrap_or_else(|e| EvalResult {
            stdout: String::new(),
            return_value: None,
            error: Some(format!("lua_eval task join: {e}")),
        })
    }

    fn running(&self) -> bool {
        self.interrupt.running()
    }

    fn interrupt(&self) -> bool {
        self.interrupt.interrupt()
    }
}

/// An interrupted cell ends failed, with the interrupt's error unless its
/// own error already is it.
fn interrupted(mut r: EvalResult) -> EvalResult {
    r.return_value = None;
    r.error = Some(match r.error.take() {
        Some(e) if e.contains(INTERRUPTED) => e,
        Some(e) => format!("{INTERRUPTED}\n{e}"),
        None => INTERRUPTED.to_string(),
    });
    r
}

/// Capture stdout + return value of evaluating `source` in `lua`.
/// Tries `return <source>` first (so bare expressions surface a
/// return_value); falls back to `source` as a statement chunk.
fn eval_in(lua: &Lua, source: &str) -> EvalResult {
    use mlua::Function;
    use std::sync::Mutex as StdMutex;

    let captured: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
    let cap_for_fn = captured.clone();
    let saved_print = lua.globals().get::<Function>("print").ok();
    let new_print = match lua.create_function(move |_, args: mlua::Variadic<mlua::Value>| {
        let mut parts = Vec::with_capacity(args.len());
        for v in args.iter() {
            parts.push(value_to_string(v));
        }
        // Print captures: poison-recover so a prior panic doesn't
        // wedge subsequent evals.
        match cap_for_fn.lock() {
            Ok(mut g) => g.push(parts.join("\t")),
            Err(p) => p.into_inner().push(parts.join("\t")),
        }
        Ok(())
    }) {
        Ok(f) => f,
        Err(e) => {
            return EvalResult {
                stdout: String::new(),
                return_value: None,
                error: Some(format!("create capture print: {e}")),
            };
        }
    };
    if let Err(e) = lua.globals().set("print", new_print) {
        return EvalResult {
            stdout: String::new(),
            return_value: None,
            error: Some(format!("install capture print: {e}")),
        };
    }

    let outcome = run_chunk(lua, source);

    if let Some(p) = saved_print {
        let _ = lua.globals().set("print", p);
    }

    let stdout = match captured.lock() {
        Ok(g) => g.join("\n"),
        Err(p) => p.into_inner().join("\n"),
    };
    match outcome {
        Ok(rv) => EvalResult {
            stdout,
            return_value: rv,
            error: None,
        },
        Err(e) => EvalResult {
            stdout,
            return_value: None,
            error: Some(e),
        },
    }
}

/// The chunk name errors carry. Unnamed, mlua names a chunk after the Rust
/// line that loaded it, and an error in the client's source would point at
/// this file.
const CHUNK: &str = "=lua_eval";

/// A cell compiled the way an interactive prompt reads it.
pub enum Cell {
    /// `return <source>` compiled: a bare expression, whose value the cell
    /// gives.
    Expression(mlua::Function),
    /// The source as statements.
    Statements(mlua::Function),
}

/// Compile `source` as `return <source>` when that compiles, else as
/// statements. Only compiling picks the form, so the cell then runs once
/// and an error it raises is its own. `name` is the chunk name errors
/// carry.
pub fn compile_cell(lua: &Lua, source: &str, name: &str) -> mlua::Result<Cell> {
    let as_expr = format!("return {source}");
    match lua.load(&as_expr).set_name(name).into_function() {
        Ok(f) => Ok(Cell::Expression(f)),
        Err(_) => lua
            .load(source)
            .set_name(name)
            .into_function()
            .map(Cell::Statements),
    }
}

fn run_chunk(lua: &Lua, source: &str) -> Result<Option<String>, String> {
    let cell = compile_cell(lua, source, CHUNK).map_err(|e| format!("{e}"))?;
    match cell {
        Cell::Expression(f) => f
            .call::<mlua::Value>(())
            .map(|v| Some(value_to_string(&v)))
            .map_err(|e| format!("{e}")),
        // call() so an explicit `return` inside the chunk still gives its
        // value.
        Cell::Statements(f) => f
            .call::<mlua::MultiValue>(())
            .map(|mv| mv.into_iter().next().map(|v| value_to_string(&v)))
            .map_err(|e| format!("{e}")),
    }
}

fn value_to_string(v: &mlua::Value) -> String {
    match v {
        mlua::Value::Nil => "nil".to_string(),
        mlua::Value::Boolean(b) => b.to_string(),
        mlua::Value::Integer(i) => i.to_string(),
        mlua::Value::Number(n) => n.to_string(),
        mlua::Value::String(s) => s.to_str().map(|s| s.to_string()).unwrap_or_default(),
        // Render tables as JSON — the mlua Debug form (`Table(Ref(0x..))`)
        // is unreadable in the qs repl for results like `dcm:locate()`.
        // Not everything is JSON-encodable (cyclic tables, non-UTF-8
        // strings, nested functions); those fall back to the Lua repr,
        // which renders them structurally (`{self={...}}`) rather than
        // as an opaque pointer.
        mlua::Value::Table(_) => match crate::host::lua_env::lua_value_to_json(v) {
            Ok(j) => serde_json::to_string_pretty(&j)
                .unwrap_or_else(|_| crate::host::lua_env::lua_value_repr(v)),
            Err(_) => crate::host::lua_env::lua_value_repr(v),
        },
        other => format!("{other:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::RunEngine;

    fn fresh_state() -> (Arc<TMutex<Option<Arc<RunEngine>>>>, ManagerLuaState) {
        let engine_slot = Arc::new(TMutex::new(None));
        let registry = Arc::new(Registry::new());
        let state = ManagerLuaState::new(engine_slot.clone(), registry);
        (engine_slot, state)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn eval_without_environment_errors() {
        let (_slot, state) = fresh_state();
        let r = state.eval("1 + 1").await;
        assert!(r.error.is_some());
        assert!(r.error.as_deref().unwrap().contains("environment not open"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn eval_expression_returns_value() {
        let (slot, state) = fresh_state();
        *slot.lock().await = Some(Arc::new(RunEngine::new(vec![])));
        let r = state.eval("1 + 2").await;
        assert!(r.error.is_none(), "{r:?}");
        assert_eq!(r.return_value.as_deref(), Some("3"));
        assert_eq!(r.stdout, "");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn eval_print_captures_stdout() {
        let (slot, state) = fresh_state();
        *slot.lock().await = Some(Arc::new(RunEngine::new(vec![])));
        let r = state.eval("print(\"hello\"); print(42)").await;
        assert!(r.error.is_none(), "{r:?}");
        assert!(r.return_value.is_none());
        assert_eq!(r.stdout, "hello\n42");
    }

    /// A cell that runs two plans, each opening one run.
    const TWO_RUNS: &str = r#"
local function one() coroutine.yield(msg.open_run({plan_name = "one"}))
    coroutine.yield(msg.close_run("success")) end
RE:run(plan(one))
RE:run(plan(one))
"#;

    /// The `gate_token` of each start document `sink` caught.
    async fn tokens(sink: &crate::callbacks::CapturingSink) -> Vec<Option<Value>> {
        sink.snapshot()
            .await
            .iter()
            .filter_map(|d| match d {
                crate::event_model::Document::Start(s) => Some(s.extra.get("gate_token").cloned()),
                _ => None,
            })
            .collect()
    }

    fn engine_with(sink: &Arc<crate::callbacks::CapturingSink>) -> Arc<RunEngine> {
        Arc::new(RunEngine::new(vec![
            sink.clone() as Arc<dyn crate::engine::DocumentSink>
        ]))
    }

    /// Every run a cell starts carries the cell's meta; the next cell's,
    /// given none, carry none.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cells_meta_reaches_every_run_it_starts_and_no_later_cells() {
        let (slot, state) = fresh_state();
        let sink = Arc::new(crate::callbacks::CapturingSink::new());
        *slot.lock().await = Some(engine_with(&sink));
        let meta = HashMap::from([("gate_token".to_owned(), Value::from("T-1"))]);
        let r = state.eval_cell(TWO_RUNS, meta).await;
        assert!(r.error.is_none(), "{r:?}");
        let r = state.eval(TWO_RUNS).await;
        assert!(r.error.is_none(), "{r:?}");
        let t1 = Some(Value::from("T-1"));
        assert_eq!(tokens(&sink).await, [t1.clone(), t1, None, None]);
    }

    /// The cell's meta wins over md the cell gives a run itself; the rest
    /// of that md stays.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cells_meta_wins_over_the_md_it_gives_its_own_run() {
        let (slot, state) = fresh_state();
        let sink = Arc::new(crate::callbacks::CapturingSink::new());
        *slot.lock().await = Some(engine_with(&sink));
        let src = r#"
local function one() coroutine.yield(msg.open_run({plan_name = "one"}))
    coroutine.yield(msg.close_run("success")) end
RE:run_async_with(plan(one), {md = {gate_token = "mine", sample = "s1"}})
"#;
        let meta = HashMap::from([("gate_token".to_owned(), Value::from("T-1"))]);
        let r = state.eval_cell(src, meta).await;
        assert!(r.error.is_none(), "{r:?}");
        let start = sink
            .snapshot()
            .await
            .into_iter()
            .find_map(|d| match d {
                crate::event_model::Document::Start(s) => Some(s),
                _ => None,
            })
            .expect("a start");
        assert_eq!(start.extra["gate_token"], "T-1");
        assert_eq!(start.extra["sample"], "s1");
    }

    /// A cell runs in a state whose `RE` is the engine the slot holds now:
    /// after a reopen, the new engine and fresh globals.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reopened_environment_gets_a_state_on_its_engine() {
        let (slot, state) = fresh_state();
        let first = Arc::new(crate::callbacks::CapturingSink::new());
        *slot.lock().await = Some(engine_with(&first));
        let r = state.eval("x = 41").await;
        assert!(r.error.is_none(), "{r:?}");
        *slot.lock().await = None;
        let second = Arc::new(crate::callbacks::CapturingSink::new());
        *slot.lock().await = Some(engine_with(&second));
        let r = state.eval(TWO_RUNS).await;
        assert!(r.error.is_none(), "{r:?}");
        assert_eq!(tokens(&first).await.len(), 0);
        assert_eq!(tokens(&second).await.len(), 2);
        let r = state.eval("x").await;
        assert_eq!(r.return_value.as_deref(), Some("nil"), "{r:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn eval_globals_persist_between_calls() {
        let (slot, state) = fresh_state();
        *slot.lock().await = Some(Arc::new(RunEngine::new(vec![])));
        let _ = state.eval("x = 41").await;
        let r = state.eval("x + 1").await;
        assert_eq!(r.return_value.as_deref(), Some("42"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn eval_lua_error_surfaces() {
        let (slot, state) = fresh_state();
        *slot.lock().await = Some(Arc::new(RunEngine::new(vec![])));
        let r = state.eval("error('boom')").await;
        assert!(r.error.is_some());
        assert!(r.error.as_deref().unwrap().contains("boom"));
        // Errors name the client's source and its line, not this file.
        let r = state.eval("# heading\nprint(1)").await;
        assert_eq!(
            r.error.as_deref(),
            Some("syntax error: lua_eval:1: unexpected symbol near '#'"),
            "{r:?}"
        );
        let r = state.eval("local x = 1\nerror('boom')").await;
        assert_eq!(
            r.error.as_deref().map(|e| e.lines().next()),
            Some(Some("runtime error: lua_eval:2: boom")),
            "{r:?}"
        );
    }

    /// A cell that compiles as an expression but fails when it runs runs
    /// once, and its own error is the one reported.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cell_that_fails_as_it_runs_runs_once() {
        let (slot, state) = fresh_state();
        *slot.lock().await = Some(Arc::new(RunEngine::new(vec![])));
        let _ = state
            .eval("function f() print('ran'); error('boom') end")
            .await;
        let r = state.eval("f()").await;
        assert_eq!(r.stdout, "ran", "{r:?}");
        assert!(r.error.as_deref().unwrap().contains("boom"), "{r:?}");
        // As a statement it would not compile; the expression's error stands.
        let r = state.eval("print('ran') or error('boom')").await;
        assert_eq!(r.stdout, "ran", "{r:?}");
        assert!(r.error.as_deref().unwrap().contains("boom"), "{r:?}");
    }

    async fn running_state() -> Arc<ManagerLuaState> {
        let (slot, state) = fresh_state();
        *slot.lock().await = Some(Arc::new(RunEngine::new(vec![])));
        let state = Arc::new(state);
        assert!(!state.interrupt(), "nothing runs before the first eval");
        state
    }

    /// Spawn `source` and wait until it holds the interpreter.
    async fn spawn_running(
        state: &Arc<ManagerLuaState>,
        source: &'static str,
    ) -> tokio::task::JoinHandle<EvalResult> {
        let s = state.clone();
        let eval = tokio::spawn(async move { s.eval(source).await });
        for _ in 0..200 {
            if state.running() {
                return eval;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("{source:?} never ran");
    }

    /// A Lua loop ends at an interrupt with its error; the interrupt does
    /// not outlive it, so the next eval runs.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_interrupt_ends_the_running_loop_and_only_it() {
        let state = running_state().await;
        let looping = spawn_running(&state, "print('looping'); while true do end").await;
        assert!(state.interrupt());
        let r = looping.await.unwrap();
        assert_eq!(r.stdout, "looping", "{r:?}");
        assert!(r.error.as_deref().unwrap().contains(INTERRUPTED), "{r:?}");
        assert!(!state.running());
        assert!(!state.interrupt(), "nothing runs between evals");
        let r = state.eval("1 + 1").await;
        assert_eq!(r.return_value.as_deref(), Some("2"), "{r:?}");
    }

    /// A cell interrupted inside a Rust call fails though it runs no Lua
    /// check before it ends, so the interrupt that found it holds.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_interrupt_fails_a_cell_that_ends_before_the_next_check() {
        let state = running_state().await;
        let blocked = spawn_running(&state, "os.execute('sleep 0.5'); done = true").await;
        assert!(state.interrupt());
        let r = blocked.await.unwrap();
        assert_eq!(r.error.as_deref(), Some(INTERRUPTED), "{r:?}");
        assert!(!state.interrupt(), "the cell has ended");
    }

    /// An interrupt in the cell's own plan aborts the plan, as ^C in
    /// bluesky's `RE(...)`, and the cell ends there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_interrupt_aborts_the_cells_own_plan() {
        use crate::event_model::{Document, ExitStatus};
        let (slot, state) = fresh_state();
        let re = Arc::new(RunEngine::new(vec![]));
        let stops = Arc::new(StdMutex::new(Vec::new()));
        let seen = stops.clone();
        re.subscribe(Arc::new(move |doc: &Document| {
            if let Document::Stop(stop) = doc {
                seen.lock()
                    .unwrap()
                    .push((stop.exit_status, stop.reason.clone()));
            }
        }));
        *slot.lock().await = Some(re.clone());
        let state = Arc::new(state);
        let cell = spawn_running(
            &state,
            "local function long_run()
                coroutine.yield(msg.open_run())
                coroutine.yield(msg.sleep(5))
                coroutine.yield(msg.close_run())
            end
            RE:run(plan(long_run)); print('after')",
        )
        .await;
        for _ in 0..200 {
            if re.state() == crate::engine::EngineRunState::Running {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let asked = std::time::Instant::now();
        assert!(state.interrupt());
        let r = cell.await.unwrap();
        assert!(asked.elapsed().as_secs() < 2, "the plan ran on");
        assert_eq!(r.stdout, "", "the cell went on: {r:?}");
        assert!(r.error.as_deref().unwrap().contains(INTERRUPTED), "{r:?}");
        assert_eq!(
            *stops.lock().unwrap(),
            [(ExitStatus::Abort, Some(INTERRUPTED.to_string()))]
        );
        assert_eq!(re.state(), crate::engine::EngineRunState::Idle);
        // The abort was the interrupted run's alone.
        let r = state
            .eval(
                "RE:run(plan(function()
                coroutine.yield(msg.open_run())
                coroutine.yield(msg.close_run())
            end))",
            )
            .await;
        assert!(
            r.return_value
                .as_deref()
                .unwrap()
                .contains("exit_status=success"),
            "{r:?}"
        );
    }

    /// A coroutine the eval starts is interrupted with it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_interrupt_reaches_into_the_evals_coroutines() {
        let state = running_state().await;
        let looping = spawn_running(
            &state,
            "local co = coroutine.wrap(function() while true do end end); co()",
        )
        .await;
        assert!(state.interrupt());
        let r = looping.await.unwrap();
        assert!(r.error.as_deref().unwrap().contains(INTERRUPTED), "{r:?}");
    }

    /// An eval waiting for the interpreter is not the one interrupted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_interrupt_leaves_a_waiting_eval_alone() {
        let state = running_state().await;
        let looping = spawn_running(&state, "while true do end").await;
        let s = state.clone();
        let waiting = tokio::spawn(async move { s.eval("1 + 1").await });
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(state.interrupt());
        let r = looping.await.unwrap();
        assert!(r.error.as_deref().unwrap().contains(INTERRUPTED), "{r:?}");
        let r = waiting.await.unwrap();
        assert_eq!(r.return_value.as_deref(), Some("2"), "{r:?}");
    }

    // -- #[lua_methods] proc-macro round-trip -------------------------------

    use std::sync::atomic::{AtomicU64, Ordering};

    pub struct Diffractometer {
        name: String,
        h: AtomicU64,
        k: AtomicU64,
        l: AtomicU64,
    }

    impl crate::core::msg::NamedObj for Diffractometer {
        fn name(&self) -> &str {
            &self.name
        }
    }

    #[bsrs_derive::lua_methods]
    impl Diffractometer {
        #[lua_method]
        pub fn set_orientation(&self, h: f64, k: f64, l: f64) -> Result<(), String> {
            self.h.store(h.to_bits(), Ordering::SeqCst);
            self.k.store(k.to_bits(), Ordering::SeqCst);
            self.l.store(l.to_bits(), Ordering::SeqCst);
            Ok(())
        }
        #[lua_method]
        pub fn current_hkl(&self) -> (f64, f64, f64) {
            (
                f64::from_bits(self.h.load(Ordering::SeqCst)),
                f64::from_bits(self.k.load(Ordering::SeqCst)),
                f64::from_bits(self.l.load(Ordering::SeqCst)),
            )
        }
        #[lua_method]
        pub fn label(&self) -> String {
            self.name.clone()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn lua_methods_proc_macro_round_trip() {
        // Build a registry with the custom device + its lua methods.
        let dx = Arc::new(Diffractometer {
            name: "dx".into(),
            h: AtomicU64::new(0_f64.to_bits()),
            k: AtomicU64::new(0_f64.to_bits()),
            l: AtomicU64::new(0_f64.to_bits()),
        });
        let mut reg = Registry::new();
        // Register a NamedObj-only role so device_names() includes it.
        // We piggy-back on the readables map via a dummy ReadableObj
        // would be heavy; just call register_lua_methods and add a
        // synthetic readable via a no-op shim.
        // Simpler: just call register_lua_methods, but then the loop in
        // build_state walks registry.device_names() (union of role
        // tables) and won't see "dx". Add a lua-only registration
        // helper here.
        reg.register_lua_methods("dx", dx.clone());
        // device_names() doesn't index lua_exposed; add a stub
        // readable so the device is published. Production code
        // registers concrete role traits anyway.
        struct StubReadable;
        impl crate::core::msg::NamedObj for StubReadable {
            fn name(&self) -> &str {
                "dx"
            }
        }
        #[async_trait::async_trait]
        impl crate::core::msg::ReadableObj for StubReadable {
            async fn read_dyn(
                &self,
            ) -> crate::core::error::Result<
                std::collections::HashMap<String, crate::core::reading::ReadingValue>,
            > {
                Ok(std::collections::HashMap::new())
            }
            async fn describe_dyn(
                &self,
            ) -> crate::core::error::Result<
                std::collections::HashMap<String, crate::event_model::DataKey>,
            > {
                Ok(std::collections::HashMap::new())
            }
        }
        reg.register_readable(
            "dx",
            Arc::new(StubReadable) as Arc<dyn crate::core::msg::ReadableObj>,
        );

        let engine_slot = Arc::new(TMutex::new(Some(Arc::new(RunEngine::new(vec![])))));
        let state = ManagerLuaState::new(engine_slot.clone(), Arc::new(reg));

        // Custom method round-trip.
        let r = state.eval("dx:set_orientation(1.5, 2.5, 3.5)").await;
        assert!(r.error.is_none(), "{r:?}");

        let r = state.eval("dx:current_hkl()").await;
        assert!(r.error.is_none(), "{r:?}");
        // Tuple return → JSON array → Lua table; render as an array.
        // value_to_string falls through to Debug for Table; the test
        // just checks it succeeded — we'll parse parts via a follow-up.
        let r = state
            .eval("local h,k,l = table.unpack(dx:current_hkl()); return h")
            .await;
        assert_eq!(r.return_value.as_deref(), Some("1.5"), "{r:?}");
        let r = state
            .eval("local h,k,l = table.unpack(dx:current_hkl()); return l")
            .await;
        assert_eq!(r.return_value.as_deref(), Some("3.5"), "{r:?}");

        // Standard userdata methods still work via __index fallback
        // (read_dyn is a no-op stub here, but the dispatch path is
        // exercised — name() returns the device name).
        let r = state.eval("dx:name()").await;
        assert_eq!(r.return_value.as_deref(), Some("dx"), "{r:?}");

        // Custom method with String return.
        let r = state.eval("dx:label()").await;
        assert_eq!(r.return_value.as_deref(), Some("dx"));

        // Arity error surfaces as a clean Lua error.
        let r = state.eval("dx:set_orientation(1.0)").await;
        assert!(r.error.is_some());
        assert!(r.error.as_deref().unwrap().contains("expected 3 args"));
    }

    // A device registered under the monitorable facet reaches the daemon Lua
    // state with that role, so `msg.monitor` / `bpp.monitor_during` accept it
    // (before the facet existed every registry device was published with
    // `monitorable: None` and those calls failed with "is not monitorable").
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn registry_positioner_is_stoppable_from_lua() {
        // `register_positioner` carries the stoppable facet, so the
        // daemon's Lua global exposes `stop()` / `stop_emergency()`
        // like the repl's `soft_motor` / `ca_motor` factories do.
        let mut reg = Registry::new();
        reg.register_positioner(
            "m1",
            Arc::new(crate::backends::soft::SoftMotor::new("m1", Some(0.0))),
        );
        let engine_slot = Arc::new(TMutex::new(Some(Arc::new(RunEngine::new(vec![])))));
        let state = ManagerLuaState::new(engine_slot, Arc::new(reg));

        let r = state.eval("tostring(m1)").await;
        assert_eq!(
            r.return_value.as_deref(),
            Some("Device(m1, [readable,movable,locatable,stoppable,monitorable])"),
            "{r:?}"
        );
        let r = state
            .eval("m1:stop(); m1:stop_emergency(); return 'ok'")
            .await;
        assert!(r.error.is_none(), "{r:?}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn registry_preparable_configurable_pausable_facets_reach_lua() {
        // Every Lua entry point that projects one of the three facets
        // resolves on a registry device (before the registry tracked
        // them, each failed with "is not preparable/configurable/pausable").
        struct Dev;
        impl crate::core::msg::NamedObj for Dev {
            fn name(&self) -> &str {
                "dev"
            }
            fn inspect_dyn(&self) -> serde_json::Value {
                serde_json::json!({"name": "dev", "type": "TestDev"})
            }
        }
        #[async_trait::async_trait]
        impl crate::core::msg::PreparableObj for Dev {
            async fn prepare_dyn(&self, _value: serde_json::Value) -> crate::core::status::Status {
                crate::core::status::Status::done()
            }
        }
        #[async_trait::async_trait]
        impl crate::core::msg::ConfigurableObj for Dev {
            async fn read_configuration_dyn(
                &self,
            ) -> crate::core::error::Result<
                std::collections::HashMap<String, crate::core::reading::ReadingValue>,
            > {
                Ok(Default::default())
            }
            async fn describe_configuration_dyn(
                &self,
            ) -> crate::core::error::Result<
                std::collections::HashMap<String, crate::event_model::DataKey>,
            > {
                Ok(Default::default())
            }
            async fn configure_dyn(
                &self,
                _args: crate::core::msg::ConfigureArgs,
            ) -> crate::core::error::Result<()> {
                Ok(())
            }
        }
        #[async_trait::async_trait]
        impl crate::core::msg::PausableObj for Dev {
            async fn pause_dyn(&self) -> crate::core::error::Result<()> {
                Ok(())
            }
            async fn resume_dyn(&self) -> crate::core::error::Result<()> {
                Ok(())
            }
        }

        let dev = Arc::new(Dev);
        let mut reg = Registry::new();
        reg.register_preparable("dev", dev.clone());
        reg.register_configurable("dev", dev.clone());
        reg.register_pausable("dev", dev);
        assert_eq!(reg.device_names(), vec!["dev".to_string()]);

        let engine_slot = Arc::new(TMutex::new(Some(Arc::new(RunEngine::new(vec![])))));
        let state = ManagerLuaState::new(engine_slot, Arc::new(reg));

        let r = state.eval("tostring(dev)").await;
        assert_eq!(
            r.return_value.as_deref(),
            Some("Device(dev, [preparable,configurable,pausable])"),
            "{r:?}"
        );
        // inspect() resolves through the preparable facet instead of
        // falling through to the `type = "Unknown"` placeholder.
        let r = state.eval("return dev:inspect().type").await;
        assert_eq!(r.return_value.as_deref(), Some("TestDev"), "{r:?}");
        for src in [
            "msg.prepare(dev, 1); return 'ok'",
            "msg.configure(dev, {a = 1}); return 'ok'",
            "msg.register_pausable(dev); return 'ok'",
            "RE:register_pausable(dev); RE:unregister_pausable(dev); return 'ok'",
        ] {
            let r = state.eval(src).await;
            assert!(r.error.is_none(), "{src}: {r:?}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn registry_monitorable_facet_is_published_to_lua() {
        struct Mon;
        impl crate::core::msg::NamedObj for Mon {
            fn name(&self) -> &str {
                "mon"
            }
        }
        #[async_trait::async_trait]
        impl crate::core::msg::ReadableObj for Mon {
            async fn read_dyn(
                &self,
            ) -> crate::core::error::Result<
                std::collections::HashMap<String, crate::core::reading::ReadingValue>,
            > {
                Ok(std::collections::HashMap::new())
            }
            async fn describe_dyn(
                &self,
            ) -> crate::core::error::Result<
                std::collections::HashMap<String, crate::event_model::DataKey>,
            > {
                Ok(std::collections::HashMap::new())
            }
        }
        #[async_trait::async_trait]
        impl crate::core::msg::MonitorableObj for Mon {
            async fn subscribe_dyn(
                &self,
            ) -> crate::core::error::Result<crate::core::subscription::Subscription> {
                let (_tx, rx) = tokio::sync::mpsc::unbounded_channel();
                Ok(crate::core::subscription::Subscription::new(
                    rx,
                    crate::core::status::SubToken::noop(),
                    "mon",
                ))
            }
        }

        let mon = Arc::new(Mon);
        let mut reg = Registry::new();
        reg.register_readable("mon", mon.clone());
        reg.register_monitorable("mon", mon);
        assert_eq!(reg.device_names(), vec!["mon".to_string()]);

        let engine_slot = Arc::new(TMutex::new(Some(Arc::new(RunEngine::new(vec![])))));
        let state = ManagerLuaState::new(engine_slot, Arc::new(reg));

        let r = state.eval("tostring(mon)").await;
        assert_eq!(
            r.return_value.as_deref(),
            Some("Device(mon, [readable,monitorable])"),
            "{r:?}"
        );
        // Both Lua entry points that project the monitorable facet resolve.
        let r = state.eval("msg.monitor(mon); return 'ok'").await;
        assert!(r.error.is_none(), "{r:?}");
        let r = state
            .eval("bpp.monitor_during(count({mon}, 1), {mon}); return 'ok'")
            .await;
        assert!(r.error.is_none(), "{r:?}");
    }
}
