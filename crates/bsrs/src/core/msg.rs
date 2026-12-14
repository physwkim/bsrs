//! `Msg` — the typed message that plans yield to the RunEngine.
//!
//! See `bluesky/src/bluesky/run_engine.py:_command_registry` for the reference
//! command set.

use crate::core::error::Interrupt;
use futures::future::BoxFuture;
use serde_json::Value;
use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// Group identifier used to tie multiple Statuses together for `Wait`.
pub type GroupId = String;

/// Callback type for `Msg::Subscribe` — receives every emitted
/// `Document`. Mirrors bluesky's positional `subs` callback.
pub type SubscribeCallback = Arc<dyn Fn(&crate::event_model::Document) + Send + Sync + 'static>;

/// Run-level metadata attached to `OpenRun`.
#[derive(Clone, Debug, Default)]
pub struct RunMetadata {
    /// Optional user-supplied scan ID.
    pub scan_id: Option<u64>,
    /// Free-form metadata.
    pub extra: HashMap<String, Value>,
    /// Optional plan name (for human-readable logs).
    pub plan_name: Option<String>,
}

/// Arguments passed to `Configure`.
#[derive(Clone, Debug, Default)]
pub struct ConfigureArgs {
    /// Configuration values to apply.
    pub values: HashMap<String, Value>,
}

/// Factory for an awaitable used by [`Msg::WaitFor`]. Each call produces a
/// fresh boxed future, so the message can be re-issued during rewind. Mirrors
/// the no-argument coroutine functions bluesky's `wait_for` accepts.
pub type AwaitableFactory =
    Arc<dyn Fn() -> BoxFuture<'static, crate::core::error::Result<()>> + Send + Sync>;

/// What the engine threw into the plan at a `yield`: the value a
/// `contingency_wrapper` finds in its [`ContingencySink`] right after the
/// message it forwarded, and re-raises with [`Msg::Raise`] once its
/// `except`/`finally` plans have run — bluesky's exception object,
/// propagating frame by frame up the plan stack.
#[derive(Clone, Debug)]
pub enum Thrown {
    /// The error a message handler failed with, shared by every region it
    /// propagates through and by the run's result.
    Error(Arc<crate::core::error::BsrsError>),
    /// A `stop`/`abort` request (`RequestStop`/`RequestAbort`), with the
    /// caller's reason — `abort(reason)`; `stop` carries none.
    Interrupt(Interrupt, Option<String>),
}

/// Sink of a [`Msg::PushContingency`] region. While a run has one on its
/// contingency stack, a message error or a `stop`/`abort` request is thrown
/// into the innermost sink and the run keeps going, instead of ending at once
/// — so the `contingency_wrapper` that owns the sink can run its
/// `except`/`finally` plans and re-raise with [`Msg::Raise`]. Mirrors how a
/// bluesky generator plan catches an exception at its `yield`.
pub type ContingencySink = Arc<std::sync::Mutex<Option<Thrown>>>;

/// The complete set of commands that plans can issue. Closed enum + `Custom`.
#[non_exhaustive]
pub enum Msg {
    /// Open a new run; engine emits `RunStart`.
    OpenRun(RunMetadata),
    /// Close the current run; engine emits `RunStop`.
    CloseRun {
        /// Final exit_status (`success` / `abort` / `fail`).
        exit_status: String,
        /// Optional reason string.
        reason: Option<String>,
    },

    /// Route a bundler-touching message to a *named* run, so several runs can
    /// be open at once (a fly scan with a `primary` and a `diagnostics` run, an
    /// outer run wrapping per-point sub-runs). The bsrs analogue of bluesky's
    /// `msg.run` field (`run_engine.py:504` `_run_bundlers: dict`): every
    /// message carries an implicit run key, `None` (an unwrapped message) being
    /// the single default run. Wrapping `inner` in `InRun` sets that key to
    /// `Some(run)`, so the engine dispatches it to the run's own [`RunBundler`](crate::engine::bundler::RunBundler),
    /// monitors, uncollected flyers and asset cache. Only the bundler-touching
    /// verbs (`OpenRun`/`CloseRun`/`Create`/`Save`/`Drop`/`DeclareStream`/
    /// `Read`/`Collect`/`Monitor`/`Unmonitor`/`Configure`/`Kickoff`) consult the
    /// key; wrapping any other verb runs it unchanged (the key is ignored,
    /// matching bluesky, which ignores `msg.run` outside the bundler path).
    /// Not nestable — an `InRun` inside an `InRun` is rejected by the engine.
    InRun {
        /// The run key this message targets.
        run: String,
        /// The bundler-touching message to dispatch under `run`.
        inner: Box<Msg>,
    },

    /// Open a new event bundle for a stream.
    Create {
        /// Stream name (e.g. `primary`).
        stream_name: String,
    },
    /// Save the open bundle as one or more `Event` documents.
    Save,
    /// Discard the open bundle.
    Drop,
    /// Pre-declare a stream from the objects behind it (bluesky
    /// `declare_stream(*objs, name=, collect=)`): the engine describes each
    /// object and emits the descriptor with its hints and configuration, as
    /// the first `Save` of a `Read` stream would.
    DeclareStream {
        /// Stream name.
        stream_name: String,
        /// The objects the stream is described from.
        objs: StreamObjs,
    },

    /// Read all signals on `obj` into the open bundle.
    Read(Arc<dyn ReadableObj>),
    /// Set a movable to a value.
    Set {
        /// Target device.
        obj: Arc<dyn MovableObj>,
        /// Setpoint.
        value: f64,
        /// Optional group for `Wait`.
        group: Option<GroupId>,
    },
    /// Trigger a detector.
    Trigger {
        /// Triggerable device.
        obj: Arc<dyn TriggerableObj>,
        /// Optional group for `Wait`.
        group: Option<GroupId>,
    },

    /// Stage a device.
    Stage(Arc<dyn StageableObj>),
    /// Unstage a device.
    Unstage(Arc<dyn StageableObj>),

    /// Stop a `Stoppable` device. `success=true` is a planned stop;
    /// `success=false` is an emergency stop (device may take defensive action).
    Stop {
        /// Stoppable device.
        obj: Arc<dyn StoppableObj>,
        /// Whether the stop is part of a normal plan (`true`) or emergency
        /// (`false`).
        success: bool,
    },

    /// Begin a fly-scan acquisition.
    Kickoff {
        /// Flyable device.
        obj: Arc<dyn FlyableObj>,
        /// Optional group.
        group: Option<GroupId>,
    },
    /// Wait for a fly-scan to finish (or signal that it should).
    Complete {
        /// Flyable device.
        obj: Arc<dyn FlyableObj>,
        /// Optional group.
        group: Option<GroupId>,
    },
    /// Collect documents from a flying detector.
    Collect {
        /// Collectable device.
        obj: Arc<dyn CollectableObj>,
        /// Optional stream name override.
        stream_name: Option<String>,
    },

    /// Read setpoint + readback from a `LocatableObj`. The result lands
    /// in the engine's `MsgResult::Location` slot and is surfaced back
    /// to the plan stream's caller (e.g. the Lua coroutine bridge) on
    /// the next `Plan::next` poll.
    Locate(Arc<dyn LocatableObj>),

    /// Subscribe a device's monitor stream.
    Monitor {
        /// Device.
        obj: Arc<dyn MonitorableObj>,
        /// Optional stream name.
        name: Option<String>,
    },
    /// Unsubscribe a device's monitor stream.
    Unmonitor(Arc<dyn MonitorableObj>),

    /// Wait for all Statuses in `group` to complete.
    Wait {
        /// Group to wait on.
        group: GroupId,
        /// Whether to error if one Status fails.
        error_on_timeout: bool,
        /// Optional timeout.
        timeout: Option<Duration>,
    },

    /// Sleep for a duration.
    Sleep(Duration),

    /// Mark a checkpoint at this point in the plan.
    Checkpoint,
    /// Drop the checkpoint cache (no-rewind region begins).
    ClearCheckpoint,

    /// Request a pause (block until `resume()` is called).
    Pause {
        /// If true, defer to the next checkpoint.
        defer: bool,
    },

    /// Configure a device (slow-changing fields).
    Configure {
        /// Target device.
        obj: Arc<dyn ConfigurableObj>,
        /// Configuration arguments.
        args: ConfigureArgs,
    },

    /// Prepare a `Preparable` device for a step or fly scan.
    /// Mirrors bluesky `Msg('prepare', flyer_object, value)`. The
    /// resulting `Status` is added to the named wait group like
    /// `Set` / `Kickoff` / `Complete`.
    Prepare {
        /// Target device.
        obj: Arc<dyn PreparableObj>,
        /// Initial state / per-scan parameters. Opaque to the engine;
        /// the device's `prepare_dyn` interprets it.
        value: Value,
        /// Optional group for `Wait`.
        group: Option<GroupId>,
    },

    /// Wait for arbitrary `Future`s — the bsrs equivalent of
    /// bluesky's `Msg('wait_for', None, awaitable_factories)`. The
    /// factories are invoked each time the message is processed, so
    /// the message can be re-issued during rewind.
    WaitFor {
        /// Awaitable factories. Each factory produces a fresh future
        /// on every call.
        factories: Vec<AwaitableFactory>,
        /// Optional timeout. If exceeded, the engine returns
        /// `BsrsError::Timeout`.
        timeout: Option<Duration>,
    },

    /// Register a device for pause/resume hooks. The engine calls
    /// `PausableObj::pause_dyn` on every registered device when it
    /// enters the pause gate, and `resume_dyn` on resume.
    RegisterPausable(Arc<dyn PausableObj>),
    /// Remove a previously-registered Pausable device.
    UnregisterPausable(Arc<dyn PausableObj>),

    /// Read a line of user input. The engine routes the `prompt`
    /// through its configured input handler (see
    /// `RunEngine::set_input_handler`); without a handler the run
    /// fails with `BsrsError::Plan`.
    Input {
        /// Prompt to display.
        prompt: String,
    },

    /// Surface the engine type name as a `MsgResult::EngineClass`.
    /// Mirrors bluesky's `Msg('RE_class')`. Useful for plans that
    /// need to introspect whether they are running under bsrs or
    /// the legacy bluesky RunEngine.
    ReClass,

    /// Add a temporary Document subscriber. Returned id lands in
    /// `MsgResult::SubscriptionId`. Mirrors bluesky's
    /// `Msg('subscribe', None, callback, name)` — `filter` is the `name`
    /// argument selecting which document types reach `cb`. Subscribers
    /// added this way are auto-removed at run end.
    Subscribe {
        /// Callback invoked for each matching document.
        cb: SubscribeCallback,
        /// Document-type selector (`DocFilter::All` for every document).
        filter: crate::event_model::DocFilter,
    },
    /// Remove a subscriber by id (the value previously returned via
    /// `MsgResult::SubscriptionId`).
    Unsubscribe(u64),

    /// Abort the plan stream cleanly: the engine fails the current run
    /// with `exit_status="fail"` and `reason = <message>`. Designed for
    /// plan-internal abort paths (e.g. a `mvr` that lost its motor
    /// connection mid-locate) so they can fail the run without
    /// panicking the async task.
    Fail(String),

    /// Re-raise what a contingency region caught, once its `except`/`finally`
    /// plans have run: the engine throws it, unchanged, into the next
    /// enclosing region, or ends the run with it — `fail` for an error, the interrupt's exit status
    /// for a `stop`/`abort`. Emitted only by `contingency_wrapper`.
    Raise(Thrown),

    /// Resume after a deferred pause / suspend.
    Resume,

    /// Install a suspender. The boxed object is opaque to the engine; the
    /// suspender registry lives in `bsrs-engine`.
    InstallSuspender {
        /// Stable identifier for later removal.
        id: u64,
        /// Opaque suspender object.
        suspender: Arc<dyn Any + Send + Sync>,
    },

    /// Remove a previously-installed suspender.
    RemoveSuspender {
        /// Identifier returned by `InstallSuspender`.
        id: u64,
    },

    /// Set whether the current region is rewindable. Mirrors bluesky's
    /// `Msg('rewindable', None, bool)`.
    Rewindable(bool),

    /// Custom user command. Dispatched via `RunEngine::register_command`.
    Custom {
        /// Command name.
        name: &'static str,
        /// Opaque payload.
        payload: Box<dyn Any + Send + Sync>,
    },

    /// Publish a pre-built `Document` directly through the engine's sinks
    /// and dynamic subscribers. Escape hatch for detector writers and
    /// other producers of `Resource`, `Datum`, `StreamResource`,
    /// `StreamDatum`, `EventPage`, or `DatumPage` documents that the
    /// standard `Read` / `Save` / `Collect` path does not construct.
    Publish(Box<crate::event_model::Document>),

    /// Begin a contingency region: push `sink` onto the engine's contingency
    /// stack. A message error that occurs before the matching
    /// [`Msg::PopContingency`] is written into the innermost sink and the run
    /// keeps going, rather than failing immediately — so the
    /// `contingency_wrapper` that owns `sink` can run its `except`/`finally`
    /// recovery. Emitted only by `contingency_wrapper`; not for direct use.
    PushContingency(ContingencySink),
    /// End the current contingency region: pop the top of the engine's
    /// contingency stack. Paired with [`Msg::PushContingency`] by
    /// `contingency_wrapper`.
    PopContingency,

    /// No-op message — useful for spinning the loop.
    Null,
}

impl Msg {
    /// Wrap `inner` so the engine routes it to the run named `run` (see
    /// [`Msg::InRun`]). Convenience for multi-run plans:
    /// `Msg::in_run("diag", Msg::Create { stream_name: "primary".into() })`.
    pub fn in_run(run: impl Into<String>, inner: Msg) -> Msg {
        Msg::InRun {
            run: run.into(),
            inner: Box::new(inner),
        }
    }

    /// Whether this message should be added to the rewind cache when the
    /// engine is in a rewindable region (between `Checkpoint` and the next
    /// `ClearCheckpoint` / non-rewindable command).
    ///
    /// Mirrors bluesky's `UNCACHEABLE_COMMANDS` set
    /// (`run_engine.py` ≈ `_UNCACHEABLE_COMMANDS`).
    ///
    /// NB: `Msg::Wait` is intentionally NOT excluded — bluesky caches `wait`
    /// (it is absent from `_UNCACHEABLE_COMMANDS`, run_engine.py:369-382), so a
    /// rewind replays the set's synchronization barrier. Dropping it would
    /// replay `[Set, Read]` without the intervening `Wait`, reading a device
    /// before its re-issued move completes (a stale value on resume-rewind).
    ///
    /// `Msg::Configure` is likewise NOT excluded — bluesky caches `configure`
    /// (also absent from `_UNCACHEABLE_COMMANDS`) and its `_configure` does not
    /// reset the checkpoint (run_engine.py:2499-2521), so a rewind replays the
    /// configure and re-applies the device's settings before the replayed
    /// trigger/read. Excluding it dropped the configure from the replay, so the
    /// re-issued acquisition ran under whatever configuration the device had
    /// drifted to during the pause instead of the one the plan requested.
    pub fn is_cacheable(&self) -> bool {
        // A run-routed message caches exactly as its inner verb would, so a
        // rewind replays `InRun`-wrapped Set/Read/Save into the same run. (A
        // wrapped OpenRun/CloseRun/Monitor stays uncacheable via the inner.)
        if let Msg::InRun { inner, .. } = self {
            return inner.is_cacheable();
        }
        !matches!(
            self,
            Msg::OpenRun(_)
                | Msg::CloseRun { .. }
                | Msg::Pause { .. }
                | Msg::Resume
                | Msg::Checkpoint
                | Msg::ClearCheckpoint
                | Msg::Monitor { .. }
                | Msg::Unmonitor(_)
                | Msg::InstallSuspender { .. }
                | Msg::RemoveSuspender { .. }
                | Msg::RegisterPausable(_)
                | Msg::UnregisterPausable(_)
                | Msg::Rewindable(_)
                | Msg::Custom { .. }
                | Msg::Publish(_)
                | Msg::Locate(_)
                | Msg::Input { .. }
                | Msg::ReClass
                | Msg::Subscribe { .. }
                | Msg::Unsubscribe(_)
                | Msg::Fail(_)
                | Msg::Raise(_)
                | Msg::PushContingency(_)
                | Msg::PopContingency
                | Msg::Null
        )
    }

    /// `Some(name)` if the message targets a named device that should
    /// be tracked across the run for cleanup. Used by the engine to
    /// build `objs_seen` / `movable_objs_touched` registers.
    pub fn obj_name(&self) -> Option<&str> {
        match self {
            Msg::InRun { inner, .. } => inner.obj_name(),
            Msg::Read(o) => Some(o.name()),
            Msg::Set { obj, .. } => Some(obj.name()),
            Msg::Trigger { obj, .. } => Some(obj.name()),
            Msg::Locate(o) => Some(o.name()),
            Msg::Stage(o) => Some(o.name()),
            Msg::Unstage(o) => Some(o.name()),
            Msg::Stop { obj, .. } => Some(obj.name()),
            Msg::Kickoff { obj, .. } => Some(obj.name()),
            Msg::Complete { obj, .. } => Some(obj.name()),
            Msg::Collect { obj, .. } => Some(obj.name()),
            Msg::Monitor { obj, .. } => Some(obj.name()),
            Msg::Unmonitor(o) => Some(o.name()),
            Msg::Configure { obj, .. } => Some(obj.name()),
            Msg::Prepare { obj, .. } => Some(obj.name()),
            Msg::RegisterPausable(o) => Some(o.name()),
            Msg::UnregisterPausable(o) => Some(o.name()),
            _ => None,
        }
    }
}

impl Clone for Msg {
    fn clone(&self) -> Self {
        match self {
            Msg::OpenRun(m) => Msg::OpenRun(m.clone()),
            Msg::CloseRun {
                exit_status,
                reason,
            } => Msg::CloseRun {
                exit_status: exit_status.clone(),
                reason: reason.clone(),
            },
            Msg::InRun { run, inner } => Msg::InRun {
                run: run.clone(),
                inner: Box::new((**inner).clone()),
            },
            Msg::Create { stream_name } => Msg::Create {
                stream_name: stream_name.clone(),
            },
            Msg::Save => Msg::Save,
            Msg::Drop => Msg::Drop,
            Msg::DeclareStream { stream_name, objs } => Msg::DeclareStream {
                stream_name: stream_name.clone(),
                objs: objs.clone(),
            },
            Msg::Read(o) => Msg::Read(o.clone()),
            Msg::Set { obj, value, group } => Msg::Set {
                obj: obj.clone(),
                value: *value,
                group: group.clone(),
            },
            Msg::Trigger { obj, group } => Msg::Trigger {
                obj: obj.clone(),
                group: group.clone(),
            },
            Msg::Stage(o) => Msg::Stage(o.clone()),
            Msg::Unstage(o) => Msg::Unstage(o.clone()),
            Msg::Stop { obj, success } => Msg::Stop {
                obj: obj.clone(),
                success: *success,
            },
            Msg::Kickoff { obj, group } => Msg::Kickoff {
                obj: obj.clone(),
                group: group.clone(),
            },
            Msg::Complete { obj, group } => Msg::Complete {
                obj: obj.clone(),
                group: group.clone(),
            },
            Msg::Collect { obj, stream_name } => Msg::Collect {
                obj: obj.clone(),
                stream_name: stream_name.clone(),
            },
            Msg::Monitor { obj, name } => Msg::Monitor {
                obj: obj.clone(),
                name: name.clone(),
            },
            Msg::Unmonitor(o) => Msg::Unmonitor(o.clone()),
            Msg::Wait {
                group,
                error_on_timeout,
                timeout,
            } => Msg::Wait {
                group: group.clone(),
                error_on_timeout: *error_on_timeout,
                timeout: *timeout,
            },
            Msg::Sleep(d) => Msg::Sleep(*d),
            Msg::Checkpoint => Msg::Checkpoint,
            Msg::ClearCheckpoint => Msg::ClearCheckpoint,
            Msg::Pause { defer } => Msg::Pause { defer: *defer },
            Msg::Configure { obj, args } => Msg::Configure {
                obj: obj.clone(),
                args: args.clone(),
            },
            Msg::Prepare { obj, value, group } => Msg::Prepare {
                obj: obj.clone(),
                value: value.clone(),
                group: group.clone(),
            },
            Msg::WaitFor { factories, timeout } => Msg::WaitFor {
                factories: factories.clone(),
                timeout: *timeout,
            },
            Msg::RegisterPausable(o) => Msg::RegisterPausable(o.clone()),
            Msg::UnregisterPausable(o) => Msg::UnregisterPausable(o.clone()),
            Msg::Input { prompt } => Msg::Input {
                prompt: prompt.clone(),
            },
            Msg::ReClass => Msg::ReClass,
            Msg::Subscribe { cb, filter } => Msg::Subscribe {
                cb: cb.clone(),
                filter: *filter,
            },
            Msg::Unsubscribe(id) => Msg::Unsubscribe(*id),
            Msg::Fail(reason) => Msg::Fail(reason.clone()),
            Msg::Raise(thrown) => Msg::Raise(thrown.clone()),
            Msg::Resume => Msg::Resume,
            Msg::InstallSuspender { id, suspender } => Msg::InstallSuspender {
                id: *id,
                suspender: suspender.clone(),
            },
            Msg::RemoveSuspender { id } => Msg::RemoveSuspender { id: *id },
            Msg::Rewindable(b) => Msg::Rewindable(*b),
            // `Custom` carries `Box<dyn Any>` which has no clone bound; cloning
            // is never the right thing for these. We collapse to `Null` so
            // higher-level code can still operate safely; in practice
            // `is_cacheable()` returns false for `Custom`, so this branch is
            // unreachable from the rewind path.
            Msg::Custom { .. } => Msg::Null,
            Msg::Publish(d) => Msg::Publish(d.clone()),
            Msg::Locate(o) => Msg::Locate(o.clone()),
            Msg::PushContingency(sink) => Msg::PushContingency(sink.clone()),
            Msg::PopContingency => Msg::PopContingency,
            Msg::Null => Msg::Null,
        }
    }
}

impl std::fmt::Debug for Msg {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Msg::OpenRun(_) => write!(f, "OpenRun"),
            Msg::CloseRun { exit_status, .. } => write!(f, "CloseRun({exit_status})"),
            Msg::InRun { run, inner } => write!(f, "InRun({run}, {inner:?})"),
            Msg::Create { stream_name } => write!(f, "Create({stream_name})"),
            Msg::Save => write!(f, "Save"),
            Msg::Drop => write!(f, "Drop"),
            Msg::DeclareStream { stream_name, .. } => write!(f, "DeclareStream({stream_name})"),
            Msg::Read(o) => write!(f, "Read({})", o.name()),
            Msg::Set { obj, value, .. } => write!(f, "Set({}, {value})", obj.name()),
            Msg::Trigger { obj, .. } => write!(f, "Trigger({})", obj.name()),
            Msg::Stage(o) => write!(f, "Stage({})", o.name()),
            Msg::Unstage(o) => write!(f, "Unstage({})", o.name()),
            Msg::Stop { obj, success } => write!(f, "Stop({}, success={success})", obj.name()),
            Msg::Kickoff { obj, .. } => write!(f, "Kickoff({})", obj.name()),
            Msg::Complete { obj, .. } => write!(f, "Complete({})", obj.name()),
            Msg::Collect { obj, .. } => write!(f, "Collect({})", obj.name()),
            Msg::Monitor { obj, .. } => write!(f, "Monitor({})", obj.name()),
            Msg::Unmonitor(o) => write!(f, "Unmonitor({})", o.name()),
            Msg::Wait { group, .. } => write!(f, "Wait({group})"),
            Msg::Sleep(d) => write!(f, "Sleep({d:?})"),
            Msg::Checkpoint => write!(f, "Checkpoint"),
            Msg::ClearCheckpoint => write!(f, "ClearCheckpoint"),
            Msg::Pause { defer } => write!(f, "Pause(defer={defer})"),
            Msg::Configure { obj, .. } => write!(f, "Configure({})", obj.name()),
            Msg::Prepare { obj, .. } => write!(f, "Prepare({})", obj.name()),
            Msg::WaitFor { factories, .. } => write!(f, "WaitFor(n={})", factories.len()),
            Msg::RegisterPausable(o) => write!(f, "RegisterPausable({})", o.name()),
            Msg::UnregisterPausable(o) => write!(f, "UnregisterPausable({})", o.name()),
            Msg::Input { prompt } => write!(f, "Input({prompt:?})"),
            Msg::ReClass => write!(f, "ReClass"),
            Msg::Subscribe { filter, .. } => write!(f, "Subscribe(<cb>, {filter:?})"),
            Msg::Unsubscribe(id) => write!(f, "Unsubscribe({id})"),
            Msg::Fail(reason) => write!(f, "Fail({reason:?})"),
            Msg::Raise(thrown) => write!(f, "Raise({thrown:?})"),
            Msg::Resume => write!(f, "Resume"),
            Msg::InstallSuspender { id, .. } => write!(f, "InstallSuspender({id})"),
            Msg::RemoveSuspender { id } => write!(f, "RemoveSuspender({id})"),
            Msg::Rewindable(b) => write!(f, "Rewindable({b})"),
            Msg::Custom { name, .. } => write!(f, "Custom({name})"),
            Msg::Publish(d) => write!(f, "Publish({})", document_label(d)),
            Msg::Locate(o) => write!(f, "Locate({})", o.name()),
            Msg::PushContingency(_) => write!(f, "PushContingency"),
            Msg::PopContingency => write!(f, "PopContingency"),
            Msg::Null => write!(f, "Null"),
        }
    }
}

fn document_label(d: &crate::event_model::Document) -> &'static str {
    use crate::event_model::Document::*;
    match d {
        Start(_) => "RunStart",
        Descriptor(_) => "EventDescriptor",
        Event(_) => "Event",
        EventPage(_) => "EventPage",
        Resource(_) => "Resource",
        Datum(_) => "Datum",
        DatumPage(_) => "DatumPage",
        StreamResource(_) => "StreamResource",
        StreamDatum(_) => "StreamDatum",
        Stop(_) => "RunStop",
    }
}

// --- Object trait aliases --------------------------------------------------
//
// These are intentionally object-safe and live here in bsrs-core so that the
// `Msg` enum does not depend on the protocols crate. The concrete protocol
// traits (`AsyncReadable`, `AsyncMovable`, ...) all extend these.

/// The objects a [`Msg::DeclareStream`] is described from — bluesky's
/// `declare_stream(*objs, name=, collect=False)` flag as a type. `Readable`
/// describes each object with `describe_dyn` (the `Read`/`Save` stream shape);
/// `Collectable` (bluesky `collect=True`) takes each object's
/// `describe_collect_dyn()[stream_name]` and errors when an object does not
/// collect into that stream.
#[derive(Clone)]
pub enum StreamObjs {
    /// Describe with `describe_dyn`.
    Readable(Vec<Arc<dyn ReadableObj>>),
    /// Describe with `describe_collect_dyn` (fly-scan streams).
    Collectable(Vec<Arc<dyn CollectableObj>>),
}

impl From<Vec<Arc<dyn ReadableObj>>> for StreamObjs {
    fn from(objs: Vec<Arc<dyn ReadableObj>>) -> Self {
        Self::Readable(objs)
    }
}

impl From<Vec<Arc<dyn CollectableObj>>> for StreamObjs {
    fn from(objs: Vec<Arc<dyn CollectableObj>>) -> Self {
        Self::Collectable(objs)
    }
}

/// Anything with a name.
pub trait NamedObj: Send + Sync {
    /// Stable identifier for logs and error messages.
    fn name(&self) -> &str;

    /// Dump the device's current state as a JSON value, for
    /// debugging and operational inspection. The default returns
    /// `{ "name": <name>, "type": "Unknown" }`. Devices should
    /// override to surface readback / setpoint / connection state /
    /// pending status / error fields — whatever a debugger needs to
    /// answer "is this device healthy and what is it doing?".
    ///
    /// The shape is unspecified beyond the `name` and `type` fields;
    /// downstream consumers (`obj:inspect()` in Lua, `bsrs qs
    /// inspect <name>` over RPC) treat it as an opaque JSON object
    /// for display.
    ///
    /// This method is sync and best-effort: it must not block on I/O
    /// or hold heavy locks. For values requiring I/O (e.g. fresh
    /// readback from a real PV), prefer caching the last observed
    /// value rather than blocking the inspect call.
    fn inspect_dyn(&self) -> serde_json::Value {
        serde_json::json!({
            "name": self.name(),
            "type": "Unknown",
        })
    }

    /// Whether the device is simulated: it runs in this process and
    /// reaches no control system. A device is taken as real unless it
    /// says otherwise.
    fn simulated(&self) -> bool {
        false
    }
}

/// Anything that can be `read()`.
#[async_trait::async_trait]
pub trait ReadableObj: NamedObj {
    /// Read all signals into a JSON-shaped reading set.
    async fn read_dyn(
        &self,
    ) -> Result<HashMap<String, crate::core::reading::ReadingValue>, crate::core::error::BsrsError>;
    /// Describe each field.
    async fn describe_dyn(
        &self,
    ) -> Result<HashMap<String, crate::event_model::DataKey>, crate::core::error::BsrsError>;
    /// Hint contributions (object name → list of fields).
    fn hint_fields(&self) -> Option<Vec<String>> {
        None
    }
    /// Staging capability query: if this readable is also a [`StageableObj`]
    /// (a detector that arms on stage, a signal that holds a monitor), return
    /// `Some(self)` so a plan can `Stage` it before the run and `Unstage` it
    /// after — mirroring bluesky staging `list(detectors) + motors`. The
    /// default is `None` (not stageable); devices that impl [`StageableObj`]
    /// override to `Some(self)`. An `Arc<Self>` receiver lets the returned
    /// handle share ownership without the device holding a self-reference. This
    /// is the static-typing analogue of bluesky's duck-typed "does it have a
    /// `stage()` method?" check.
    fn as_stageable(self: Arc<Self>) -> Option<Arc<dyn StageableObj>> {
        None
    }
    /// Triggering capability query, the [`as_stageable`] of `trigger()`: a
    /// readable that must acquire before it has anything to read returns
    /// `Some(self)`, and every plan that reads a bundle triggers it and waits
    /// first — bluesky's `isinstance(obj, Triggerable)` in `trigger_and_read`
    /// (plan_stubs.py:1457). The default is `None` (read as it stands).
    ///
    /// [`as_stageable`]: ReadableObj::as_stageable
    fn as_triggerable(self: Arc<Self>) -> Option<Arc<dyn TriggerableObj>> {
        None
    }
    /// Whether this readable also writes external assets, i.e. it emits
    /// `StreamResource` / `StreamDatum` documents alongside its Event. Default
    /// `false`; only asset-writing readables (e.g. `StandardDetector` in step
    /// mode) return `true`. The engine tracks a bundle's read objects that
    /// return `true` and drains their [`collect_asset_docs_dyn`] at `save`,
    /// mirroring bluesky's `check_supports(obj, WritesStreamAssets)` gate in
    /// `maybe_collect_asset_docs` (bundlers.py:444).
    ///
    /// [`collect_asset_docs_dyn`]: ReadableObj::collect_asset_docs_dyn
    fn writes_external_assets(&self) -> bool {
        false
    }
    /// Drain external-asset documents (`StreamResource` / `StreamDatum`) for
    /// frames written since the last call, each `StreamDatum` stamped with
    /// `descriptor` — the EventDescriptor UID the engine composed for the event
    /// bundle this read landed in. The engine broadcasts them right before the
    /// Event on `Msg::Save`, so a consumer can link the step scan's frame data
    /// back to the event's descriptor. This is the step-mode analogue of
    /// [`CollectableObj::collect_stream_docs_dyn`] and a port of bluesky's
    /// `_pack_external_assets` on `save` (bundlers.py:610). Default yields none;
    /// only readables that also write external assets override it.
    async fn collect_asset_docs_dyn(
        &self,
        _descriptor: &str,
    ) -> Result<Vec<crate::event_model::Document>, crate::core::error::BsrsError> {
        Ok(Vec::new())
    }
    /// This object's configuration view, if it has one. The engine reads
    /// `read_configuration`/`describe_configuration` through it to fill the
    /// descriptor's per-object `configuration` — bluesky's
    /// `isinstance(obj, Configurable)` gate in `_StreamCache.ensure_cached`
    /// (bundlers.py:93-130). Default `None`: the object still gets a
    /// `configuration` entry in the descriptor, with empty data/keys, exactly
    /// as bluesky gives non-Configurable objects empty cache dicts.
    fn as_configurable(&self) -> Option<&dyn ConfigurableObj> {
        None
    }
}

/// Anything that can be moved (set to a value).
#[async_trait::async_trait]
pub trait MovableObj: NamedObj {
    /// Move and return a `Status`.
    async fn set_dyn(&self, value: f64) -> crate::core::status::Status;
    /// Engine-side hook invoked on pause for every object that this
    /// run has set. Defaults to a no-op so existing impls keep
    /// working; overrides should delegate to the device's own stop
    /// path. Mirrors bluesky's `_stop_movable_objects` walk.
    async fn stop_on_pause(&self, success: bool) -> Result<(), crate::core::error::BsrsError> {
        let _ = success;
        Ok(())
    }
    /// Staging capability query — the movable analogue of
    /// [`ReadableObj::as_stageable`], so a plan stages `list(detectors) +
    /// motors` uniformly. Default `None` (no library motor is stageable today);
    /// a stageable motor overrides to `Some(self)`.
    fn as_stageable(self: Arc<Self>) -> Option<Arc<dyn StageableObj>> {
        None
    }
}

/// Setpoint + readback record returned by [`LocatableObj::locate_dyn`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct DynLocation {
    /// Where the device was last requested to move.
    pub setpoint: f64,
    /// Where the device currently is.
    pub readback: f64,
}

/// Anything with a notion of "where it is" + "where it's going".
/// Required by `mvr` plan stub for relative motion.
#[async_trait::async_trait]
pub trait LocatableObj: MovableObj {
    /// Read setpoint + readback in one round-trip.
    async fn locate_dyn(&self) -> Result<DynLocation, crate::core::error::BsrsError>;
}

/// Anything that can be safely stopped (`Stoppable` from bluesky.protocols).
/// Engine dispatches `Msg::Stop` to this trait.
#[async_trait::async_trait]
pub trait StoppableObj: NamedObj {
    /// Safely stop the device. `success` mirrors `bluesky.protocols.Stoppable`.
    async fn stop_dyn(&self, success: bool) -> Result<(), crate::core::error::BsrsError>;
}

/// Anything that can be triggered.
#[async_trait::async_trait]
pub trait TriggerableObj: NamedObj {
    /// Trigger and return a `Status`.
    async fn trigger_dyn(&self) -> crate::core::status::Status;
}

/// Anything that can be staged/unstaged.
#[async_trait::async_trait]
pub trait StageableObj: NamedObj {
    /// Stage.
    async fn stage_dyn(&self) -> Result<(), crate::core::error::BsrsError>;
    /// Unstage.
    async fn unstage_dyn(&self) -> Result<(), crate::core::error::BsrsError>;
}

/// Anything that can be flown (kickoff/complete).
#[async_trait::async_trait]
pub trait FlyableObj: NamedObj {
    /// Begin acquisition.
    async fn kickoff_dyn(&self) -> crate::core::status::Status;
    /// Wait for completion.
    async fn complete_dyn(&self) -> crate::core::status::Status;
    /// Engine-side hook invoked on pause for every object that this
    /// run has kickoff'd. Default no-op; override on flyers that
    /// should stop their hardware when the engine pauses.
    async fn stop_on_pause(&self, success: bool) -> Result<(), crate::core::error::BsrsError> {
        let _ = success;
        Ok(())
    }
    /// This object's collectable view, if it has one — the flyer twin of
    /// [`ReadableObj::as_configurable`]. The engine records the collectable of
    /// every kicked-off flyer so it can drain any that were kicked off but
    /// never explicitly collected before the run closes (bluesky's
    /// `RunBundler.backstop_collect`, bundlers.py:1190). A flyer that is also
    /// [`CollectableObj`] returns `Some(self)`; the default — a pure flyer with
    /// no buffered data to drain — yields `None`.
    fn as_collectable(self: Arc<Self>) -> Option<Arc<dyn CollectableObj>> {
        None
    }
}

/// Anything that can be `prepare()`'d for a step / fly scan.
/// Object-safe analogue of [`crate::core::ext`]'s `Preparable` trait.
#[async_trait::async_trait]
pub trait PreparableObj: NamedObj {
    /// Prepare; returned `Status` resolves when the device is ready.
    async fn prepare_dyn(&self, value: Value) -> crate::core::status::Status;
}

/// Devices that want pause/resume hooks called on them by the engine.
/// Mirrors `bluesky.protocols.Pausable` — the engine walks every
/// registered `PausableObj` on pause (after `stop_on_pause` runs) and
/// on resume.
#[async_trait::async_trait]
pub trait PausableObj: NamedObj {
    /// Called after the engine enters the pause gate.
    async fn pause_dyn(&self) -> Result<(), crate::core::error::BsrsError>;
    /// Called just before the engine resumes the message loop.
    async fn resume_dyn(&self) -> Result<(), crate::core::error::BsrsError>;
}

/// Anything that can be collected (Flyable companion).
#[async_trait::async_trait]
pub trait CollectableObj: NamedObj {
    /// Describe the stream(s) this object will collect into.
    async fn describe_collect_dyn(
        &self,
    ) -> Result<
        HashMap<String, HashMap<String, crate::event_model::DataKey>>,
        crate::core::error::BsrsError,
    >;
    /// Yield events. Empty vec if nothing buffered.
    async fn collect_dyn(
        &self,
    ) -> Result<
        Vec<(String, HashMap<String, Value>, HashMap<String, f64>)>,
        crate::core::error::BsrsError,
    >;
    /// Drain stream-asset documents (`StreamResource` / `StreamDatum`) buffered
    /// since the last call, each `StreamDatum` stamped with `descriptor` — the
    /// EventDescriptor UID the engine just composed for this collect stream.
    /// The engine broadcasts the returned documents so consumers can link
    /// stream data back to the descriptor that describes its data keys
    /// (CBEM-13). Default yields none; asset-writing collectables (e.g.
    /// `StandardDetector`) override it.
    async fn collect_stream_docs_dyn(
        &self,
        _descriptor: &str,
    ) -> Result<Vec<crate::event_model::Document>, crate::core::error::BsrsError> {
        Ok(Vec::new())
    }
    /// Hint contributions for this object's collect stream(s) — the
    /// collect-path twin of [`ReadableObj::hint_fields`]. bluesky reads one
    /// `obj.hints` whichever path declares the stream (`maybe_update_hints`,
    /// utils/__init__.py:2003), so an object that is both readable and
    /// collectable returns the same fields here.
    fn hint_fields(&self) -> Option<Vec<String>> {
        None
    }
    /// This object's configuration view, if it has one — the collect-path
    /// twin of [`ReadableObj::as_configurable`], read when the engine
    /// declares this object's collect stream(s) (bluesky `describe_collect`
    /// runs `ensure_cached` + `_prepare_stream`, bundlers.py:814-819).
    fn as_configurable(&self) -> Option<&dyn ConfigurableObj> {
        None
    }
}

/// Anything that can be subscribed to (monitor stream). A monitorable
/// object is also `Readable`: the engine uses `describe_dyn` for the monitor
/// stream's `EventDescriptor`. A subscription made while the object holds a
/// reading starts with it pending, so the first Event carries the current
/// value (ophyd `subscribe(run=True)`, ophyd-async `_SignalCache.subscribe`);
/// the engine seeds nothing itself.
#[async_trait::async_trait]
pub trait MonitorableObj: ReadableObj {
    /// Subscribe. The `Subscription`'s key must be one of the data keys
    /// `describe_dyn` returns: the engine keys every monitor Event by it.
    async fn subscribe_dyn(
        &self,
    ) -> Result<crate::core::subscription::Subscription, crate::core::error::BsrsError>;
}

/// Anything that can be configured.
#[async_trait::async_trait]
pub trait ConfigurableObj: NamedObj {
    /// Read the current configuration.
    async fn read_configuration_dyn(
        &self,
    ) -> Result<HashMap<String, crate::core::reading::ReadingValue>, crate::core::error::BsrsError>;
    /// Describe configuration fields.
    async fn describe_configuration_dyn(
        &self,
    ) -> Result<HashMap<String, crate::event_model::DataKey>, crate::core::error::BsrsError>;
    /// Apply a configuration change.
    async fn configure_dyn(&self, args: ConfigureArgs)
        -> Result<(), crate::core::error::BsrsError>;
}

/// Stable identifier returned by `RunEngine::subscribe`.
pub type SubscriptionId = u64;

/// Side-channel result from the most recently-processed `Msg`. Producers
/// that yield `Msg`s (Lua coroutines, async-fn plans) can poll
/// `RunEngine::take_msg_result` after each yield to see what the engine
/// did with the Msg. Plans that need the result inline receive it through
/// [`PlanItem::Respond`](crate::core::plan::PlanItem::Respond).
///
/// `MsgResult` reflects the *engine's* observable effect — it is not a
/// promise that the operation has fully completed. For grouped
/// Set/Trigger/Kickoff/Complete, the `Status` is added to the named
/// wait group; the result reports that group name. For ungrouped
/// (synchronous) variants, the engine has already awaited completion
/// before writing the result.
#[derive(Debug, Clone)]
pub enum MsgResult {
    /// No useful result for this Msg kind.
    None,
    /// `OpenRun` produced a fresh run-start UID.
    OpenRun {
        /// Run-start UID.
        uid: String,
    },
    /// `Set` / `Trigger` / `Kickoff` / `Complete` issued a Status that
    /// was added to the given wait group. Plans pair this with a
    /// matching `Msg::Wait { group }`.
    Status {
        /// Wait group the Status was added to.
        group: String,
    },
    /// `Wait` finished. `done` is true when every member of the group
    /// completed, false when a move-on timeout (`error_on_timeout=false`)
    /// elapsed with members still pending. Plans loop on this — e.g.
    /// `collect_while_completing` collects each period until `done`.
    WaitComplete {
        /// Whether the whole group completed (vs. a move-on timeout).
        done: bool,
    },
    /// `Read` produced a reading per signal. Same shape as the engine
    /// stored into the bundler.
    Reading {
        /// `field_name` → `ReadingValue`.
        data: HashMap<String, crate::core::reading::ReadingValue>,
    },
    /// `Locate` produced a setpoint + readback pair.
    Location {
        /// Where the device was last requested to move.
        setpoint: f64,
        /// Where the device currently is.
        readback: f64,
    },
    /// `CloseRun` finished. Engine reports the exit status it just
    /// emitted in the RunStop document.
    CloseRun {
        /// `success` / `abort` / `fail` / etc.
        exit_status: String,
    },
    /// `Msg::Input` produced a string from the configured handler.
    Input {
        /// The user's response.
        text: String,
    },
    /// `Msg::ReClass` — the engine identifies itself.
    EngineClass {
        /// Stable identifier — `"bsrs.RunEngine"`.
        name: &'static str,
    },
    /// `Msg::Subscribe` returned an id; pair with `Msg::Unsubscribe`
    /// to remove early. Otherwise the engine drops it at run end.
    SubscriptionId {
        /// Stable subscription id.
        id: SubscriptionId,
    },
}
