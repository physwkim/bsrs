//! Plan queue + plan history. Mirrors `bluesky_queueserver`'s
//! `PlanQueueOperations`: a FIFO queue of pending items, plus a history
//! of completed items.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::VecDeque;
use uuid::Uuid;

/// One queued plan item: the submitted item's own keys, plus the ones the
/// server owns (`item_uid`, `user`, `user_group`, `result`).
///
/// `args` and `kwargs` are kept apart, as submitted, and not as one nested
/// value: this struct is what `queue_get`, its `running_item` and
/// `history_get` all serialize, so a client reads a queued, a running and a
/// finished item by the same keys it submitted the item with.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct QueuedItem {
    /// Stable item identifier (UUID v4).
    pub item_uid: String,
    /// Discriminator — `"plan"` for plans (the only kind we support).
    pub item_type: String,
    /// Plan / function name.
    pub name: String,
    /// Positional arguments, as submitted.
    pub args: Value,
    /// Keyword arguments, as submitted.
    pub kwargs: Value,
    /// Free-form metadata attached by the submitter.
    #[serde(default)]
    pub meta: Value,
    /// User who submitted this item (from params["user"], mirrors bluesky).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// User group of the submitter (from params["user_group"]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_group: Option<String>,
    /// Result of running this item (set when moved into the history).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
}

impl QueuedItem {
    /// Build a plan item from the submitted item, allocating a fresh UID.
    ///
    /// Takes the whole submitted item and lifts `args` / `kwargs` / `meta`
    /// out of it, so the one place that reads a request's item is here. A
    /// `meta` that is not an object is refused: none of it would reach the
    /// item's runs, which would go out unmarked.
    pub fn plan(name: impl Into<String>, item: Value) -> Result<Self, String> {
        let meta = match item.get("meta") {
            None | Some(Value::Null) => Value::Null,
            Some(m @ Value::Object(_)) => m.clone(),
            Some(_) => return Err("item.meta must be an object".into()),
        };
        Ok(Self {
            item_uid: Uuid::new_v4().to_string(),
            item_type: "plan".into(),
            name: name.into(),
            args: item.get("args").cloned().unwrap_or_else(|| json!([])),
            kwargs: item.get("kwargs").cloned().unwrap_or_else(|| json!({})),
            meta,
            user: None,
            user_group: None,
            result: None,
        })
    }

    /// Build an instruction item (e.g. `queue_stop`), allocating a fresh UID.
    pub fn instruction(name: impl Into<String>) -> Self {
        Self {
            item_uid: Uuid::new_v4().to_string(),
            item_type: "instruction".into(),
            name: name.into(),
            args: Value::Null,
            kwargs: Value::Null,
            meta: Value::Null,
            user: None,
            user_group: None,
            result: None,
        }
    }

    /// The arguments in the shape a `PlanFactory` takes
    /// (`{"args": [...], "kwargs": {...}}`).
    pub fn plan_args(&self) -> Value {
        json!({ "args": self.args, "kwargs": self.kwargs })
    }

    /// Attach a result (used when archiving into history).
    pub fn with_result(mut self, result: ItemResult) -> Self {
        let mut v = json!({ "exit_status": result.exit_status, "run_uids": result.run_uids });
        if let Some(reason) = result.reason {
            v["reason"] = reason.into();
        }
        self.result = Some(v);
        self
    }
}

/// What a history entry's `result` says an item came to. Every entry lists
/// the runs it opened, empty for one that opened none, as
/// bluesky-queueserver's `result.run_uids` does (plan_queue_ops.py
/// `_set_processed_item_as_completed`).
#[derive(Debug, Clone, PartialEq)]
pub struct ItemResult {
    pub exit_status: String,
    pub run_uids: Vec<String>,
    pub reason: Option<String>,
}

impl ItemResult {
    /// An item that opened no run: an instruction, or a plan that could not
    /// start.
    pub fn no_run(exit_status: &str, reason: Option<String>) -> Self {
        Self {
            exit_status: exit_status.into(),
            run_uids: Vec::new(),
            reason,
        }
    }
}

/// Queue + history. Both have stable `*_uid` strings that change every
/// time the underlying VecDeque mutates.
#[derive(Default, Debug)]
pub struct PlanQueue {
    items: VecDeque<QueuedItem>,
    history: VecDeque<QueuedItem>,
    queue_uid: String,
    history_uid: String,
}

impl PlanQueue {
    /// Build empty.
    pub fn new() -> Self {
        Self {
            items: VecDeque::new(),
            history: VecDeque::new(),
            queue_uid: Uuid::new_v4().to_string(),
            history_uid: Uuid::new_v4().to_string(),
        }
    }
    fn bump_queue_uid(&mut self) {
        self.queue_uid = Uuid::new_v4().to_string();
        // Every queue mutation passes through here (it is what keeps
        // queue_uid honest), so it is also the single owner of the
        // depth gauge.
        #[cfg(feature = "metrics")]
        crate::qs::metrics::queue_depth(self.items.len());
    }
    fn bump_history_uid(&mut self) {
        self.history_uid = Uuid::new_v4().to_string();
    }
    /// Stable UID identifying the *current* queue contents.
    pub fn queue_uid(&self) -> &str {
        &self.queue_uid
    }
    /// Stable UID identifying the *current* history contents.
    pub fn history_uid(&self) -> &str {
        &self.history_uid
    }
    /// Append.
    pub fn push_back(&mut self, item: QueuedItem) {
        self.items.push_back(item);
        self.bump_queue_uid();
    }
    /// Pop the next item.
    pub fn pop_front(&mut self) -> Option<QueuedItem> {
        let it = self.items.pop_front();
        if it.is_some() {
            self.bump_queue_uid();
        }
        it
    }
    /// Length.
    pub fn len(&self) -> usize {
        self.items.len()
    }
    /// Empty?
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
    /// Snapshot the queue.
    pub fn snapshot(&self) -> Vec<QueuedItem> {
        self.items.iter().cloned().collect()
    }
    /// Look up by UID.
    pub fn get_by_uid(&self, uid: &str) -> Option<&QueuedItem> {
        self.items.iter().find(|i| i.item_uid == uid)
    }
    /// 0-based index of the item with `uid`, or `None` if absent. Used by
    /// `queue_item_move_batch`'s `reorder` to sort a batch into queue order.
    pub fn index_of_uid(&self, uid: &str) -> Option<usize> {
        self.items.iter().position(|i| i.item_uid == uid)
    }
    /// Update an item by UID, preserving the UID. Returns the new item if found.
    pub fn update(&mut self, uid: &str, replacement: QueuedItem) -> Option<QueuedItem> {
        let pos = self.items.iter().position(|i| i.item_uid == uid)?;
        let mut new_item = replacement;
        new_item.item_uid = uid.to_string();
        self.items[pos] = new_item.clone();
        self.bump_queue_uid();
        Some(new_item)
    }
    /// Replace an item by UID with a fresh UID (bluesky `replace=True` behaviour).
    pub fn replace_at_uid(&mut self, uid: &str, new_item: QueuedItem) -> Option<QueuedItem> {
        let pos = self.items.iter().position(|i| i.item_uid == uid)?;
        self.items[pos] = new_item.clone();
        self.bump_queue_uid();
        Some(new_item)
    }
    /// Remove an item by UID. Returns the removed item if found.
    pub fn remove_by_uid(&mut self, uid: &str) -> Option<QueuedItem> {
        let pos = self.items.iter().position(|i| i.item_uid == uid)?;
        let r = self.items.remove(pos);
        if r.is_some() {
            self.bump_queue_uid();
        }
        r
    }
    /// Move an item identified by UID to position `dest` (0-based).
    /// Returns the moved item if found.
    pub fn move_to(&mut self, uid: &str, dest: usize) -> Option<QueuedItem> {
        let pos = self.items.iter().position(|i| i.item_uid == uid)?;
        let it = self.items.remove(pos)?;
        let dest = dest.min(self.items.len());
        self.items.insert(dest, it.clone());
        self.bump_queue_uid();
        Some(it)
    }
    /// Move item `uid` to the position immediately before `ref_uid`.
    /// Returns the moved item if both UIDs exist.
    pub fn move_before_uid(&mut self, uid: &str, ref_uid: &str) -> Option<QueuedItem> {
        let pos = self.items.iter().position(|i| i.item_uid == uid)?;
        let it = self.items.remove(pos)?;
        let ref_pos = self.items.iter().position(|i| i.item_uid == ref_uid)?;
        self.items.insert(ref_pos, it.clone());
        self.bump_queue_uid();
        Some(it)
    }
    /// Move item `uid` to the position immediately after `ref_uid`.
    /// Returns the moved item if both UIDs exist.
    pub fn move_after_uid(&mut self, uid: &str, ref_uid: &str) -> Option<QueuedItem> {
        let pos = self.items.iter().position(|i| i.item_uid == uid)?;
        let it = self.items.remove(pos)?;
        let ref_pos = self.items.iter().position(|i| i.item_uid == ref_uid)?;
        self.items.insert(ref_pos + 1, it.clone());
        self.bump_queue_uid();
        Some(it)
    }
    /// Prepend an item to the queue (insert at position 0).
    pub fn push_front(&mut self, item: QueuedItem) {
        self.items.push_front(item);
        self.bump_queue_uid();
    }
    /// Insert at 0-based index `idx`, clamped to `0..=len`.
    pub fn insert_at(&mut self, idx: usize, item: QueuedItem) {
        let idx = idx.min(self.items.len());
        self.items.insert(idx, item);
        self.bump_queue_uid();
    }
    /// Insert `item` immediately before the item whose `item_uid == ref_uid`.
    /// Returns `false` (and does not mutate) if `ref_uid` is not found.
    pub fn insert_before_uid(&mut self, ref_uid: &str, item: QueuedItem) -> bool {
        match self.items.iter().position(|i| i.item_uid == ref_uid) {
            Some(pos) => {
                self.items.insert(pos, item);
                self.bump_queue_uid();
                true
            }
            None => false,
        }
    }
    /// Insert `item` immediately after the item whose `item_uid == ref_uid`.
    /// Returns `false` (and does not mutate) if `ref_uid` is not found.
    pub fn insert_after_uid(&mut self, ref_uid: &str, item: QueuedItem) -> bool {
        match self.items.iter().position(|i| i.item_uid == ref_uid) {
            Some(pos) => {
                self.items.insert(pos + 1, item);
                self.bump_queue_uid();
                true
            }
            None => false,
        }
    }
    /// Clear all pending items.
    pub fn clear(&mut self) {
        if !self.items.is_empty() {
            self.items.clear();
            self.bump_queue_uid();
        }
    }

    // -- history -----------------------------------------------------------

    /// Snapshot the history.
    pub fn history_snapshot(&self) -> Vec<QueuedItem> {
        self.history.iter().cloned().collect()
    }
    /// History size.
    pub fn history_size(&self) -> usize {
        self.history.len()
    }
    /// Append a finished item to the history.
    pub fn push_history(&mut self, item: QueuedItem) {
        self.history.push_back(item);
        self.bump_history_uid();
    }
    /// Clear history.
    pub fn clear_history(&mut self) {
        if !self.history.is_empty() {
            self.history.clear();
            self.bump_history_uid();
        }
    }
}
