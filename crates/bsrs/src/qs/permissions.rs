//! RBAC for the JSON-RPC dispatcher.
//!
//! bsrs-qs ships with an opt-in role-based access control layer. By
//! default the server runs *permissive* (any caller is treated as group
//! `primary`, and `primary` allows everything). When the server is
//! built with [`ServerBuilder::permissions_path`](crate::qs::ServerBuilder),
//! a TOML file is loaded at startup and consulted on every RPC.
//!
//! ## File shape
//!
//! ```toml
//! default_group = "primary"
//!
//! [user_groups.primary]
//! allowed_plans   = [".*"]
//! allowed_devices = [".*"]
//!
//! [user_groups.viewer]
//! read_only       = true
//! allowed_plans   = []
//! allowed_devices = []
//!
//! [user_groups.admin]
//! admin           = true
//! allowed_plans   = [".*"]
//! allowed_devices = [".*"]
//!
//! [user_groups.gate]
//! allowed_plans   = [".*"]
//! allowed_devices = [".*"]
//! allowed_methods = ["status", "queue_get", "queue_item_add", "queue_start"]
//!
//! [api_keys]
//! "k-primary-abc" = "primary"
//! "k-viewer-xyz"  = "viewer"
//! "k-admin-001"   = "admin"
//! "k-gate-007"    = "gate"
//! ```
//!
//! Callers identify themselves by adding `"api_key": "k-..."` to the
//! JSON-RPC `params`. Without an api_key, the request is treated as
//! `default_group`.
//!
//! `allowed_methods`, when present, is the exact set of method names the
//! group may call; any other method is denied before the class rules
//! below, which still apply to the methods it lists. Absent, the class
//! rules alone decide. A name no method has fails the load.
//!
//! ## Method classes
//!
//! Methods are bucketed into [`MethodClass`]:
//! - [`MethodClass::Info`] — `ping`, `status`, `*_get`, `*_existing`,
//!   `*_allowed`, `lock_info`, `task_*`, `permissions_get`,
//!   `manager_test`, `manager_version`. Always allowed.
//! - [`MethodClass::QueueAdd`] — `queue_item_add` / `queue_item_add_batch`
//!   / `queue_item_execute`. Validate the plan name against the
//!   group's `allowed_plans` regex set, and every registered device the
//!   item's arguments name against its `allowed_devices`.
//! - [`MethodClass::QueueMutate`] — other queue ops, environment
//!   ops, RE control. Denied for `read_only` groups.
//! - [`MethodClass::Admin`] — `permissions_*`, `manager_stop`,
//!   `manager_kill`, `script_upload`, `function_execute`,
//!   `kernel_interrupt`. Allowed only for groups with `admin = true`.
//! - [`MethodClass::Lock`] — `lock`, `unlock`. Always allowed (the
//!   lock subsystem has its own key check).

use regex::Regex;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::RwLock;

/// Bucket a method falls into for the purposes of permission checks.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum MethodClass {
    /// Read-only, harmless to all groups.
    Info,
    /// Adds a plan to the queue / executes a one-off plan; the plan
    /// name in `params` must match the group's `allowed_plans`.
    QueueAdd,
    /// Mutates queue / environment / RE state. Blocked for read-only
    /// groups.
    QueueMutate,
    /// Manager-level operations (kill, reload permissions, ...).
    /// Allowed only for `admin = true` groups.
    Admin,
    /// `lock` / `unlock` — uses its own key check, RBAC just allows it.
    Lock,
    /// Method not registered for RBAC; the dispatcher will return
    /// `METHOD_NOT_FOUND`.
    Unknown,
}

/// Classify a method name. Mirrors the dispatch table in `dispatch.rs`.
pub fn classify(method: &str) -> MethodClass {
    match method {
        // Read-only / informational.
        "ping" | "status" | "config_get" | "queue_get" | "history_get" | "plans_allowed"
        | "plans_existing" | "devices_allowed" | "devices_existing" | "device_inspect"
        | "queue_item_get" | "lock_info" | "task_status" | "task_result" | "permissions_get"
        | "manager_test" | "manager_version" | "re_runs" => MethodClass::Info,

        // Queue add — plan-name-checked.
        "queue_item_add" | "queue_item_add_batch" | "queue_item_execute" | "queue_item_update" => {
            MethodClass::QueueAdd
        }

        // State-mutating.
        "queue_item_remove"
        | "queue_item_remove_batch"
        | "queue_item_move"
        | "queue_item_move_batch"
        | "queue_clear"
        | "queue_start"
        | "queue_stop"
        | "queue_stop_cancel"
        | "queue_autostart"
        | "queue_mode_set"
        | "history_clear"
        | "environment_open"
        | "environment_close"
        | "environment_destroy"
        | "environment_update"
        | "re_pause"
        | "re_resume"
        | "re_abort"
        | "re_halt"
        | "re_stop"
        | "re_metadata"
        | "re_runs_clear" => MethodClass::QueueMutate,

        // Admin-only.
        "permissions_reload" | "permissions_set" | "manager_stop" | "manager_kill"
        | "script_upload" | "function_execute" | "kernel_interrupt" | "lua_eval" => {
            MethodClass::Admin
        }

        // Lock subsystem — has its own auth.
        "lock" | "unlock" => MethodClass::Lock,

        _ => MethodClass::Unknown,
    }
}

// ---------------------------------------------------------------------------

/// On-disk permissions file (TOML).
#[derive(Debug, Deserialize, Default)]
struct File {
    #[serde(default)]
    default_group: Option<String>,
    #[serde(default)]
    user_groups: HashMap<String, GroupFile>,
    #[serde(default)]
    api_keys: HashMap<String, String>,
}

#[derive(Debug, Deserialize, Default, Clone)]
struct GroupFile {
    #[serde(default)]
    read_only: bool,
    #[serde(default)]
    admin: bool,
    #[serde(default)]
    allowed_plans: Vec<String>,
    #[serde(default)]
    allowed_devices: Vec<String>,
    #[serde(default)]
    allowed_methods: Option<Vec<String>>,
}

/// Resolved per-group policy with compiled regexes.
#[derive(Debug, Clone)]
pub struct GroupPolicy {
    /// `read_only` groups can call `Info` and `Lock` methods only.
    pub read_only: bool,
    /// `admin` groups may call `Admin` methods.
    pub admin: bool,
    /// Regexes; a plan name passes if any matches.
    pub allowed_plans: Vec<Regex>,
    /// Regexes; a device name passes if any matches.
    pub allowed_devices: Vec<Regex>,
    /// Exact method names the group may call; `None` allows every method
    /// the class rules allow.
    pub allowed_methods: Option<HashSet<String>>,
}

impl GroupPolicy {
    fn permissive_root() -> Self {
        Self {
            read_only: false,
            admin: true,
            allowed_plans: vec![Regex::new(".*").unwrap()],
            allowed_devices: vec![Regex::new(".*").unwrap()],
            allowed_methods: None,
        }
    }
    fn permissive_primary() -> Self {
        Self {
            read_only: false,
            admin: false,
            allowed_plans: vec![Regex::new(".*").unwrap()],
            allowed_devices: vec![Regex::new(".*").unwrap()],
            allowed_methods: None,
        }
    }
    fn from_file(g: &GroupFile) -> Result<Self, String> {
        let to_re = |xs: &[String]| -> Result<Vec<Regex>, String> {
            xs.iter()
                .map(|s| Regex::new(s).map_err(|e| format!("regex {s:?}: {e}")))
                .collect()
        };
        if let Some(m) = g
            .allowed_methods
            .iter()
            .flatten()
            .find(|m| classify(m) == MethodClass::Unknown)
        {
            return Err(format!("allowed_methods: no method named {m:?}"));
        }
        Ok(Self {
            read_only: g.read_only,
            admin: g.admin,
            allowed_plans: to_re(&g.allowed_plans)?,
            allowed_devices: to_re(&g.allowed_devices)?,
            allowed_methods: g
                .allowed_methods
                .as_ref()
                .map(|ms| ms.iter().cloned().collect()),
        })
    }
    fn plan_allowed(&self, name: &str) -> bool {
        self.allowed_plans.iter().any(|r| r.is_match(name))
    }
    fn device_allowed(&self, name: &str) -> bool {
        self.allowed_devices.iter().any(|r| r.is_match(name))
    }
}

/// Live RBAC state. Hot-reloadable via [`Permissions::reload`].
pub struct Permissions {
    inner: RwLock<Inner>,
}

struct Inner {
    /// `false` for the no-file permissive default — all methods are
    /// allowed for every caller regardless of group classification.
    /// `true` once a permissions.toml has been loaded.
    enforced: bool,
    default_group: String,
    groups: HashMap<String, GroupPolicy>,
    api_keys: HashMap<String, String>,
    /// Source path (for `permissions_reload`). `None` for in-memory permissive.
    path: Option<PathBuf>,
}

impl Permissions {
    /// Build a permissive default: no api_keys, two preconfigured
    /// groups (`root`, `primary`) both allow-everything, and
    /// enforcement disabled. Used when no `--permissions` file
    /// is configured — preserves the pre-RBAC behavior where every
    /// method is allowed.
    pub fn permissive() -> Self {
        let mut groups = HashMap::new();
        groups.insert("root".to_string(), GroupPolicy::permissive_root());
        groups.insert("primary".to_string(), GroupPolicy::permissive_primary());
        Self {
            inner: RwLock::new(Inner {
                enforced: false,
                default_group: "primary".into(),
                groups,
                api_keys: HashMap::new(),
                path: None,
            }),
        }
    }

    /// Load a permissions file from disk. Returns the loaded Permissions
    /// or a stringified error.
    pub fn load_from_file(path: impl AsRef<Path>) -> Result<Self, String> {
        let p = path.as_ref().to_path_buf();
        let text = std::fs::read_to_string(&p).map_err(|e| format!("read {}: {e}", p.display()))?;
        let file: File =
            toml::from_str(&text).map_err(|e| format!("parse {}: {e}", p.display()))?;
        let default_group = file
            .default_group
            .clone()
            .unwrap_or_else(|| "primary".into());
        let mut groups: HashMap<String, GroupPolicy> = HashMap::new();
        for (name, g) in &file.user_groups {
            groups.insert(name.clone(), GroupPolicy::from_file(g)?);
        }
        if !groups.contains_key(&default_group) {
            return Err(format!(
                "default_group {default_group:?} has no matching [user_groups.{default_group}] section"
            ));
        }
        Ok(Self {
            inner: RwLock::new(Inner {
                enforced: true,
                default_group,
                groups,
                api_keys: file.api_keys,
                path: Some(p),
            }),
        })
    }

    /// Re-read the configured file. Errors leave the existing state in
    /// place. Returns `Err("no source file")` for in-memory permissive.
    pub fn reload(&self) -> Result<(), String> {
        let path = {
            let g = self.inner.read().unwrap();
            g.path.clone().ok_or("no source file")?
        };
        let new = Self::load_from_file(&path)?;
        let new_inner = new.inner.into_inner().unwrap();
        let mut g = self.inner.write().unwrap();
        *g = new_inner;
        Ok(())
    }

    /// Determine the caller's group from `params`. Looks for `api_key`
    /// (string) and consults the configured map; falls back to
    /// `default_group`.
    pub fn resolve_group(&self, params: &Value) -> String {
        let g = self.inner.read().unwrap();
        if let Some(key) = params.get("api_key").and_then(|v| v.as_str()) {
            if let Some(group) = g.api_keys.get(key) {
                return group.clone();
            }
        }
        g.default_group.clone()
    }

    /// Authorize `method` for `group`: first the group's
    /// `allowed_methods`, if it has one, then the method's class. On
    /// `QueueAdd`, also validate
    /// **every** plan name in `params["item"]["name"]` /
    /// `params["items"][].name` (queueserver convention) — denying if
    /// *any* item is outside the group's `allowed_plans` — and every string
    /// in those items' `args` / `kwargs` that `is_device` takes for a
    /// device name against its `allowed_devices`, as bluesky-queueserver's
    /// `validate_plan` checks a plan's device parameters.
    /// Returns `Ok(())` on success, `Err(reason)` on denial.
    ///
    /// When `Permissions` was built via [`Self::permissive`] (no file
    /// configured), `check()` always returns `Ok` — the dispatcher
    /// behaves as it did before RBAC.
    pub fn check(
        &self,
        method: &str,
        params: &Value,
        group: &str,
        is_device: impl Fn(&str) -> bool,
    ) -> Result<(), String> {
        let g = self.inner.read().unwrap();
        if !g.enforced {
            return Ok(());
        }
        let policy = g.groups.get(group).ok_or_else(|| {
            format!("RBAC: caller's group {group:?} is not configured in permissions.toml")
        })?;
        if let Some(methods) = &policy.allowed_methods {
            if !methods.contains(method) {
                return Err(format!(
                    "RBAC: group {group:?} may not call '{method}' (allowed_methods)"
                ));
            }
        }
        match classify(method) {
            MethodClass::Info | MethodClass::Lock => Ok(()),
            MethodClass::Unknown => Ok(()),
            MethodClass::QueueAdd => {
                if policy.read_only {
                    return Err(format!(
                        "RBAC: group {group:?} is read-only; '{method}' denied"
                    ));
                }
                for name in plan_names_from_params(params) {
                    if !policy.plan_allowed(&name) {
                        return Err(format!(
                            "RBAC: group {group:?} not allowed to run plan {name:?}"
                        ));
                    }
                }
                for item in items_from_params(params) {
                    let mut names = Vec::new();
                    for part in ["args", "kwargs"] {
                        device_names(item.get(part), &is_device, &mut names);
                    }
                    if let Some(name) = names.into_iter().find(|n| !policy.device_allowed(n)) {
                        return Err(format!(
                            "RBAC: group {group:?} not allowed to use device {name:?}"
                        ));
                    }
                }
                Ok(())
            }
            MethodClass::QueueMutate => {
                if policy.read_only {
                    Err(format!(
                        "RBAC: group {group:?} is read-only; '{method}' denied"
                    ))
                } else {
                    Ok(())
                }
            }
            MethodClass::Admin => {
                if policy.admin {
                    Ok(())
                } else {
                    Err(format!(
                        "RBAC: group {group:?} is not admin; '{method}' denied"
                    ))
                }
            }
        }
    }

    /// Filter `plan_names` to those allowed for `group`.
    /// Returns `plan_names` unchanged when RBAC is not enforced or the group
    /// is not found (tolerates absent / unknown user_group).
    pub fn filter_plans_for_group<'a>(
        &self,
        group: &str,
        plan_names: &'a [String],
    ) -> Vec<&'a String> {
        let g = self.inner.read().unwrap();
        if !g.enforced {
            return plan_names.iter().collect();
        }
        match g.groups.get(group) {
            Some(policy) => plan_names
                .iter()
                .filter(|n| policy.plan_allowed(n))
                .collect(),
            None => plan_names.iter().collect(), // unknown group → return all
        }
    }

    /// Filter `device_names` to those allowed for `group`.
    /// Returns `device_names` unchanged when RBAC is not enforced or the group
    /// is not found (tolerates absent / unknown user_group). Mirrors
    /// [`Permissions::filter_plans_for_group`] against the group's
    /// `allowed_devices` regex set.
    pub fn filter_devices_for_group<'a>(
        &self,
        group: &str,
        device_names: &'a [String],
    ) -> Vec<&'a String> {
        let g = self.inner.read().unwrap();
        if !g.enforced {
            return device_names.iter().collect();
        }
        match g.groups.get(group) {
            Some(policy) => device_names
                .iter()
                .filter(|n| policy.device_allowed(n))
                .collect(),
            None => device_names.iter().collect(), // unknown group → return all
        }
    }

    /// True if `group` has `admin = true`. Used by the dispatcher to
    /// gate per-task lookups (admin-originated task results stay
    /// readable only by other admins).
    pub fn is_admin(&self, group: &str) -> bool {
        let g = self.inner.read().unwrap();
        if !g.enforced {
            return true;
        }
        g.groups.get(group).map(|p| p.admin).unwrap_or(false)
    }

    /// Snapshot the current policy for `permissions_get`. Returns a
    /// JSON object that mirrors the bluesky-queueserver
    /// `user_group_permissions` shape:
    ///
    /// ```json
    /// {"user_groups": {"primary": {"allowed_plans": [...], "allowed_devices": [...]}}}
    /// ```
    pub fn snapshot_for_get(&self) -> serde_json::Value {
        use serde_json::json;
        let g = self.inner.read().unwrap();
        let mut user_groups = serde_json::Map::new();
        for (name, p) in &g.groups {
            user_groups.insert(
                name.clone(),
                json!({
                    "allowed_plans": p.allowed_plans.iter().map(|r| r.as_str()).collect::<Vec<_>>(),
                    "allowed_devices": p.allowed_devices.iter().map(|r| r.as_str()).collect::<Vec<_>>(),
                    "read_only": p.read_only,
                    "admin": p.admin,
                    "allowed_methods": p.allowed_methods.as_ref().map(|ms| {
                        let mut ms: Vec<&str> = ms.iter().map(String::as_str).collect();
                        ms.sort_unstable();
                        ms
                    }),
                }),
            );
        }
        json!({ "user_groups": user_groups })
    }
}

/// The plan items of a queueserver-shape `params`: `params.item`
/// (single-add) and every entry of `params.items` (batch-add).
fn items_from_params(params: &Value) -> impl Iterator<Item = &Value> {
    let batch = params.get("items").and_then(Value::as_array);
    params
        .get("item")
        .into_iter()
        .chain(batch.into_iter().flatten())
}

/// Every string anywhere in `v` that `is_device` takes for a device name.
fn device_names<'a>(
    v: Option<&'a Value>,
    is_device: &impl Fn(&str) -> bool,
    out: &mut Vec<&'a str>,
) {
    match v {
        Some(Value::String(s)) if is_device(s) => out.push(s),
        Some(Value::Array(a)) => a.iter().for_each(|v| device_names(Some(v), is_device, out)),
        Some(Value::Object(m)) => m
            .values()
            .for_each(|v| device_names(Some(v), is_device, out)),
        _ => {}
    }
}

/// Extract every plan name from a queueserver-shape `params`:
/// `params.item.name` (single-add) or every entry of
/// `params.items[].name` (batch-add). Returning all names lets the
/// caller reject when *any* item is outside the policy — fixes a
/// batch-add bypass where only the first plan name was checked.
fn plan_names_from_params(params: &Value) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(name) = params
        .get("item")
        .and_then(|v| v.get("name"))
        .and_then(|v| v.as_str())
    {
        out.push(name.to_string());
    }
    if let Some(arr) = params.get("items").and_then(|v| v.as_array()) {
        for it in arr {
            if let Some(name) = it.get("name").and_then(|v| v.as_str()) {
                out.push(name.to_string());
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn no_devices(_: &str) -> bool {
        false
    }

    #[test]
    fn permissive_default_allows_everything() {
        // No file configured → enforcement disabled → every method
        // succeeds for every group, including admin-class methods
        // for non-admin groups.
        let p = Permissions::permissive();
        let pp = json!({});
        assert!(p
            .check("queue_item_add", &pp, "primary", no_devices)
            .is_ok());
        assert!(p.check("re_pause", &pp, "primary", no_devices).is_ok());
        assert!(p.check("manager_kill", &pp, "root", no_devices).is_ok());
        assert!(p.check("manager_kill", &pp, "primary", no_devices).is_ok());
    }

    #[test]
    fn read_only_blocks_mutation() {
        let toml = r#"
            default_group = "viewer"
            [user_groups.viewer]
            read_only = true
            [user_groups.primary]
            allowed_plans = [".*"]
            allowed_devices = [".*"]
        "#;
        let path = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(path.path(), toml).unwrap();
        let p = Permissions::load_from_file(path.path()).unwrap();
        assert_eq!(p.resolve_group(&json!({})), "viewer");
        assert!(p.check("status", &json!({}), "viewer", no_devices).is_ok());
        assert!(p
            .check("queue_item_add", &json!({}), "viewer", no_devices)
            .is_err());
        assert!(p
            .check("re_pause", &json!({}), "viewer", no_devices)
            .is_err());
    }

    #[test]
    fn plan_regex_filter() {
        let toml = r#"
            default_group = "scientist"
            [user_groups.scientist]
            allowed_plans = ["count", "scan.*"]
            allowed_devices = [".*"]
        "#;
        let path = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(path.path(), toml).unwrap();
        let p = Permissions::load_from_file(path.path()).unwrap();
        let g = "scientist";
        assert!(p
            .check(
                "queue_item_add",
                &json!({"item": {"name": "count"}}),
                g,
                no_devices
            )
            .is_ok());
        assert!(p
            .check(
                "queue_item_add",
                &json!({"item": {"name": "scan_grid"}}),
                g,
                no_devices
            )
            .is_ok());
        assert!(p
            .check(
                "queue_item_add",
                &json!({"item": {"name": "fly"}}),
                g,
                no_devices
            )
            .is_err());
    }

    #[test]
    fn api_key_resolves_group() {
        let toml = r#"
            default_group = "primary"
            [user_groups.primary]
            allowed_plans = [".*"]
            [user_groups.viewer]
            read_only = true
            [api_keys]
            "k-view" = "viewer"
        "#;
        let path = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(path.path(), toml).unwrap();
        let p = Permissions::load_from_file(path.path()).unwrap();
        assert_eq!(p.resolve_group(&json!({"api_key": "k-view"})), "viewer");
        assert_eq!(p.resolve_group(&json!({})), "primary");
        assert_eq!(p.resolve_group(&json!({"api_key": "unknown"})), "primary");
    }

    #[test]
    fn batch_add_denies_when_any_item_disallowed() {
        // R1.1: a malicious caller could pass [{name: "count"}, {name:
        // "fly"}] and the prior single-name check would let it through.
        // Now ALL items are validated.
        let toml = r#"
            default_group = "scientist"
            [user_groups.scientist]
            allowed_plans = ["count"]
            allowed_devices = [".*"]
        "#;
        let path = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(path.path(), toml).unwrap();
        let p = Permissions::load_from_file(path.path()).unwrap();

        // Single allowed name → ok.
        assert!(p
            .check(
                "queue_item_add_batch",
                &json!({"items": [{"name": "count"}]}),
                "scientist",
                no_devices
            )
            .is_ok());

        // Two items, second disallowed → must deny.
        let r = p.check(
            "queue_item_add_batch",
            &json!({"items": [{"name": "count"}, {"name": "fly"}]}),
            "scientist",
            no_devices,
        );
        assert!(r.is_err(), "expected deny, got {r:?}");
        assert!(
            r.unwrap_err().contains("fly"),
            "error must name the offending plan"
        );
    }

    /// Every device an item's arguments name is checked against
    /// `allowed_devices`: `mv`'s motors, `scan`'s and `rel_scan`'s detectors
    /// and motor, by position or keyword, in a batch too. A string that names
    /// no device is not a device.
    #[test]
    fn device_arguments_must_be_allowed() {
        let p = load(
            r#"
            default_group = "user"
            [user_groups.user]
            allowed_plans = [".*"]
            allowed_devices = ["det1", "m1"]
        "#,
        )
        .unwrap();
        let is_device = |n: &str| ["det1", "det2", "m1", "m2"].contains(&n);
        let check = |method: &str, params: Value| p.check(method, &params, "user", is_device);
        let item = |name: &str, args: Value, kwargs: Value| json!({"item": {"name": name, "args": args, "kwargs": kwargs}});
        for (method, params, device) in [
            (
                "queue_item_execute",
                item("mv", json!(["m1", 1, "m2", 2]), json!({})),
                "m2",
            ),
            (
                "queue_item_add",
                item("scan", json!([["det1", "det2"], "m1", 0, 1, 3]), json!({})),
                "det2",
            ),
            (
                "queue_item_add",
                item(
                    "rel_scan",
                    json!([["det1"]]),
                    json!({"motor": "m2", "start": 0, "stop": 1, "num": 3}),
                ),
                "m2",
            ),
            (
                "queue_item_update",
                item("mv", json!(["m2", 1]), json!({})),
                "m2",
            ),
            (
                "queue_item_add_batch",
                json!({"items": [{"name": "mv", "args": ["m1", 1]}, {"name": "mv", "args": ["m2", 1]}]}),
                "m2",
            ),
        ] {
            let e = check(method, params).expect_err(method);
            assert!(e.contains(&format!("{device:?}")), "{method}: {e}");
        }
        assert!(check(
            "queue_item_add",
            item(
                "scan",
                json!([["det1"], "m1", 0, 1, 3]),
                json!({"md": {"sample": "m3"}})
            )
        )
        .is_ok());
    }

    #[test]
    fn is_admin_reflects_group_flag() {
        let toml = r#"
            default_group = "primary"
            [user_groups.primary]
            allowed_plans = [".*"]
            [user_groups.boss]
            admin = true
            allowed_plans = [".*"]
        "#;
        let path = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(path.path(), toml).unwrap();
        let p = Permissions::load_from_file(path.path()).unwrap();
        assert!(!p.is_admin("primary"));
        assert!(p.is_admin("boss"));
        // Permissive default treats everyone as admin (enforcement off).
        assert!(Permissions::permissive().is_admin("anyone"));
    }

    #[test]
    fn classify_buckets() {
        assert_eq!(classify("ping"), MethodClass::Info);
        assert_eq!(classify("status"), MethodClass::Info);
        assert_eq!(classify("queue_item_add"), MethodClass::QueueAdd);
        assert_eq!(classify("queue_clear"), MethodClass::QueueMutate);
        assert_eq!(classify("re_pause"), MethodClass::QueueMutate);
        assert_eq!(classify("manager_kill"), MethodClass::Admin);
        assert_eq!(classify("lock"), MethodClass::Lock);
        assert_eq!(classify("does_not_exist"), MethodClass::Unknown);
    }

    fn load(toml: &str) -> Result<Permissions, String> {
        let path = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(path.path(), toml).unwrap();
        Permissions::load_from_file(path.path())
    }

    const METHOD_LIST: &str = r#"
        default_group = "primary"
        [user_groups.primary]
        allowed_plans = [".*"]
        [user_groups.gate]
        allowed_plans = ["count"]
        allowed_methods = ["status", "queue_item_add", "lua_eval"]
    "#;

    #[test]
    fn allowed_methods_admits_listed_methods() {
        let p = load(METHOD_LIST).unwrap();
        assert!(p.check("status", &json!({}), "gate", no_devices).is_ok());
        assert!(p
            .check(
                "queue_item_add",
                &json!({"item": {"name": "count"}}),
                "gate",
                no_devices
            )
            .is_ok());
    }

    #[test]
    fn allowed_methods_refuses_unlisted_methods() {
        let p = load(METHOD_LIST).unwrap();
        let r = p.check("queue_start", &json!({}), "gate", no_devices);
        assert!(r.unwrap_err().contains("allowed_methods"));
        // Even a method every class rule allows.
        assert!(p.check("ping", &json!({}), "gate", no_devices).is_err());
    }

    #[test]
    fn allowed_methods_absent_keeps_class_rules() {
        let p = load(METHOD_LIST).unwrap();
        assert!(p
            .check("queue_start", &json!({}), "primary", no_devices)
            .is_ok());
        assert!(p.check("ping", &json!({}), "primary", no_devices).is_ok());
        assert!(p
            .check("lua_eval", &json!({}), "primary", no_devices)
            .is_err());
    }

    #[test]
    fn allowed_methods_never_widens_the_class_rules() {
        let p = load(METHOD_LIST).unwrap();
        // Listed, but admin-class for a non-admin group.
        assert!(p.check("lua_eval", &json!({}), "gate", no_devices).is_err());
        // Listed, but the plan is outside allowed_plans.
        assert!(p
            .check(
                "queue_item_add",
                &json!({"item": {"name": "fly"}}),
                "gate",
                no_devices
            )
            .is_err());
    }

    #[test]
    fn allowed_methods_with_an_unknown_name_fails_the_load() {
        let r = load(
            r#"
            default_group = "gate"
            [user_groups.gate]
            allowed_methods = ["status", "queue_strat"]
        "#,
        );
        let e = r.err().expect("load must fail");
        assert!(e.contains("queue_strat"), "{e}");
    }

    #[test]
    fn snapshot_shape() {
        let p = Permissions::permissive();
        let snap = p.snapshot_for_get();
        assert!(snap.get("user_groups").is_some());
        assert!(snap["user_groups"]["primary"]["allowed_plans"].is_array());
        let snap = load(METHOD_LIST).unwrap().snapshot_for_get();
        assert_eq!(
            snap["user_groups"]["gate"]["allowed_methods"],
            json!(["lua_eval", "queue_item_add", "status"])
        );
        assert_eq!(
            snap["user_groups"]["primary"]["allowed_methods"],
            serde_json::Value::Null
        );
    }
}
