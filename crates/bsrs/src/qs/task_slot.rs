//! Generation-stamped slot for whatever the manager is executing: the
//! queue worker, a single item, or a task (`lua_eval`, `function_execute`).
//!
//! The slot is the **synchronous claim on the manager leaving idle**, and
//! the single owner of that transition and of the one back: a claim is
//! granted only from `idle`, moves the manager state to what it executes
//! under the same lock, and its release returns the state to `idle`. So the
//! state reads `executing_queue` or `executing_task` exactly while a claim
//! is live, and no two claims run side by side, as bluesky-queueserver
//! refuses a plan or a task unless the manager is idle. Each claim carries a
//! generation number; releases are generation-checked, so a stale claim's
//! release can never clear a successor's claim or its state, and a handle
//! registered after a forced [`QueueTaskSlot::take`] is aborted instead of
//! leaking an untracked task.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::sync::Mutex as StdMutex;

use tokio::task::AbortHandle;

use crate::qs::state::{EState, EngineState};

/// Slot state: at most one live claim, stamped with its generation. The
/// abort handle arrives via [`QueueTaskSlot::register`] after the spawn
/// (a `JoinHandle` does not exist until `tokio::spawn` returns).
pub(crate) struct QueueTaskSlot {
    inner: StdMutex<SlotInner>,
    /// The manager state a claim moves; locked inside `inner`, never around it.
    state: Arc<StdMutex<EngineState>>,
    /// Set when a live claim released the slot, cleared by whoever acts on
    /// it. The worker that just finished cannot start the queue behind it
    /// — its own claim is live until it returns — so the release has to be
    /// announced to someone else.
    worker_finished: AtomicBool,
}

struct SlotInner {
    next_gen: u64,
    entry: Option<Entry>,
}

struct Entry {
    generation: u64,
    handle: Option<AbortHandle>,
}

impl QueueTaskSlot {
    pub(crate) fn new(state: Arc<StdMutex<EngineState>>) -> Self {
        QueueTaskSlot {
            inner: StdMutex::new(SlotInner {
                next_gen: 0,
                entry: None,
            }),
            state,
            worker_finished: AtomicBool::new(false),
        }
    }

    /// Claim the slot to execute as `busy` (`ExecutingQueue` or
    /// `ExecutingTask`). Refused, with the manager state, unless the manager
    /// is idle — the caller must not spawn anything then. The returned guard
    /// releases the claim on drop (generation-checked, so a stale guard is
    /// inert).
    pub(crate) fn claim(self: &Arc<Self>, busy: EState) -> Result<SlotClaim, Option<EState>> {
        let mut inner = self.inner.lock().unwrap();
        let mut st = self.state.lock().unwrap();
        if inner.entry.is_some() || st.state != Some(EState::Idle) {
            return Err(st.state);
        }
        st.state = Some(busy);
        let generation = inner.next_gen;
        inner.next_gen += 1;
        inner.entry = Some(Entry {
            generation,
            handle: None,
        });
        Ok(SlotClaim {
            slot: self.clone(),
            generation,
        })
    }

    /// Attach the spawned worker's abort handle to its claim. If the claim
    /// is no longer current — the worker already finished, or a forced
    /// [`take`](Self::take) revoked it between spawn and register — the
    /// handle is aborted instead (a no-op on a finished task; kills an
    /// otherwise-untracked orphan after a revoke).
    pub(crate) fn register(&self, generation: u64, handle: AbortHandle) {
        let mut inner = self.inner.lock().unwrap();
        match &mut inner.entry {
            Some(e) if e.generation == generation => e.handle = Some(handle),
            _ => handle.abort(),
        }
    }

    /// Forced revoke (environment_destroy, manager_stop, server shutdown):
    /// empty the slot and hand back the live worker's handle for aborting.
    /// The revoked claim's later drop is generation-checked and inert; the
    /// revoker sets the state.
    pub(crate) fn take(&self) -> Option<AbortHandle> {
        self.inner
            .lock()
            .unwrap()
            .entry
            .take()
            .and_then(|e| e.handle)
    }

    fn finish(&self, generation: u64) {
        let mut inner = self.inner.lock().unwrap();
        if matches!(&inner.entry, Some(e) if e.generation == generation) {
            inner.entry = None;
            self.state.lock().unwrap().state = Some(EState::Idle);
            // After the slot is free, so whoever reads this can claim it.
            self.worker_finished.store(true, Ordering::SeqCst);
        }
    }

    /// Has a worker released the slot since this was last asked?
    ///
    /// Read by the rep thread, which is the one that may act on it: the
    /// queue behind a finished worker can be armed and non-empty, and
    /// starting it goes through `queue_start`, which blocks on the engine
    /// lock and therefore cannot run inside the runtime.
    pub(crate) fn take_worker_finished(&self) -> bool {
        self.worker_finished.swap(false, Ordering::SeqCst)
    }
}

/// RAII claim on the queue-task slot. The worker holds it for its whole
/// run; dropping it (normal exit or abort-induced future drop) releases
/// the slot — but only if this claim is still the current generation.
pub(crate) struct SlotClaim {
    slot: Arc<QueueTaskSlot>,
    generation: u64,
}

impl SlotClaim {
    pub(crate) fn generation(&self) -> u64 {
        self.generation
    }
}

impl Drop for SlotClaim {
    fn drop(&mut self) {
        self.slot.finish(self.generation);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A slot over a manager that is idle.
    fn idle_slot() -> (Arc<QueueTaskSlot>, Arc<StdMutex<EngineState>>) {
        let state = Arc::new(StdMutex::new(EngineState {
            state: Some(EState::Idle),
            ..Default::default()
        }));
        (Arc::new(QueueTaskSlot::new(state.clone())), state)
    }

    fn manager(state: &StdMutex<EngineState>) -> Option<EState> {
        state.lock().unwrap().state
    }

    /// A real AbortHandle whose task parks until aborted (or told to stop).
    async fn parked_handle() -> (tokio::task::JoinHandle<()>, AbortHandle) {
        let join = tokio::spawn(std::future::pending::<()>());
        let handle = join.abort_handle();
        (join, handle)
    }

    #[tokio::test]
    async fn claim_is_exclusive_until_released() {
        let (slot, state) = idle_slot();
        let c1 = slot.claim(EState::ExecutingQueue).expect("first claim");
        assert_eq!(
            slot.claim(EState::ExecutingTask).err(),
            Some(Some(EState::ExecutingQueue)),
            "second claim while live"
        );
        drop(c1);
        assert_eq!(manager(&state), Some(EState::Idle));
        assert!(
            slot.claim(EState::ExecutingTask).is_ok(),
            "claim after release"
        );
    }

    #[tokio::test]
    async fn a_claim_holds_the_manager_in_what_it_executes() {
        let (slot, state) = idle_slot();
        let task = slot.claim(EState::ExecutingTask).expect("claim");
        assert_eq!(manager(&state), Some(EState::ExecutingTask));
        drop(task);
        assert_eq!(manager(&state), Some(EState::Idle));
        state.lock().unwrap().state = Some(EState::EnvironmentClosed);
        assert_eq!(
            slot.claim(EState::ExecutingTask).err(),
            Some(Some(EState::EnvironmentClosed)),
            "a claim is granted only from idle"
        );
    }

    #[tokio::test]
    async fn stale_release_does_not_clear_successor() {
        let (slot, state) = idle_slot();
        let c1 = slot.claim(EState::ExecutingTask).expect("first claim");
        // Forced revoke (env_destroy path), then a successor claims.
        assert!(slot.take().is_none(), "no handle registered yet");
        state.lock().unwrap().state = Some(EState::Idle);
        let c2 = slot
            .claim(EState::ExecutingQueue)
            .expect("claim after take");
        // The revoked task ends later; its release must not clear the
        // successor's claim or its state.
        drop(c1);
        assert_eq!(manager(&state), Some(EState::ExecutingQueue));
        assert!(slot.claim(EState::ExecutingTask).is_err());
        drop(c2);
        assert_eq!(manager(&state), Some(EState::Idle));
    }

    #[tokio::test]
    async fn register_after_release_aborts_the_handle() {
        let (slot, state) = idle_slot();
        let c1 = slot.claim(EState::ExecutingQueue).expect("claim");
        let generation = c1.generation();
        // Worker finished before the spawner could register its handle.
        drop(c1);
        let (join, handle) = parked_handle().await;
        slot.register(generation, handle);
        assert_eq!(manager(&state), Some(EState::Idle));
        let err = join.await.expect_err("task must be aborted");
        assert!(err.is_cancelled());
    }

    #[tokio::test]
    async fn register_after_revoke_aborts_the_handle() {
        let (slot, state) = idle_slot();
        let c1 = slot.claim(EState::ExecutingQueue).expect("claim");
        let generation = c1.generation();
        // Forced revoke lands between spawn and register.
        assert!(slot.take().is_none());
        let (join, handle) = parked_handle().await;
        slot.register(generation, handle);
        let err = join.await.expect_err("task must be aborted");
        assert!(err.is_cancelled());
        drop(c1); // stale release, inert
        assert_eq!(manager(&state), Some(EState::ExecutingQueue));
    }

    #[tokio::test]
    async fn take_returns_the_registered_handle() {
        let (slot, state) = idle_slot();
        let claim = slot.claim(EState::ExecutingQueue).expect("claim");
        let (join, handle) = parked_handle().await;
        slot.register(claim.generation(), handle);
        let taken = slot.take().expect("registered handle");
        taken.abort();
        let err = join.await.expect_err("task must be aborted");
        assert!(err.is_cancelled());
        drop(claim); // stale release, inert
        state.lock().unwrap().state = Some(EState::Idle);
        assert!(slot.claim(EState::ExecutingQueue).is_ok());
    }
}
