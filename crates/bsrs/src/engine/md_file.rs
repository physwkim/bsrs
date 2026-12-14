//! `RE.md` kept in a file, so it outlives the engine: bluesky's
//! `RE.md = PersistentDict(directory)`. What it is for, above all, is
//! `scan_id`: a restarted daemon numbers its next run after its last one.

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde_json::Value;

use crate::core::error::{BsrsError, Result};

/// A file holding `RE.md` as one JSON object. A change is written whole to a
/// fresh file renamed over the old one, so a crash leaves the old contents or
/// the new, never a mix.
#[derive(Debug, Clone)]
pub struct MdFile {
    path: PathBuf,
}

impl MdFile {
    /// The file at `path`; nothing is read or written yet.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    /// Where the file lives.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// What the file holds: empty when there is no file yet.
    pub fn load(&self) -> Result<HashMap<String, Value>> {
        let bytes = match std::fs::read(&self.path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(HashMap::new()),
            Err(e) => return Err(self.error(e)),
        };
        serde_json::from_slice(&bytes).map_err(|e| self.error(e))
    }

    /// Make `md` what the file holds, on disk before this returns.
    pub fn save(&self, md: &HashMap<String, Value>) -> Result<()> {
        // Unique per writer: two daemons on one file must not rename each
        // other's half-written file away.
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = SEQ.fetch_add(1, Ordering::Relaxed);
        let mut tmp = self.path.clone().into_os_string();
        tmp.push(format!(".{}.{n}.tmp", std::process::id()));
        let tmp = PathBuf::from(tmp);
        let sorted: BTreeMap<_, _> = md.iter().collect();
        let written = (|| {
            if let Some(dir) = self.path.parent().filter(|d| !d.as_os_str().is_empty()) {
                std::fs::create_dir_all(dir)?;
            }
            {
                let mut f = std::fs::File::create(&tmp)?;
                f.write_all(&serde_json::to_vec_pretty(&sorted)?)?;
                f.sync_all()?;
            }
            replace(&tmp, &self.path)
        })();
        written.map_err(|e| {
            let _ = std::fs::remove_file(&tmp);
            self.error(e)
        })
    }

    fn error(&self, e: impl std::fmt::Display) -> BsrsError {
        BsrsError::Other(format!("RE.md file {}: {e}", self.path.display()))
    }
}

/// Rename `from` over `to`, the rename on disk before this returns.
#[cfg(not(windows))]
fn replace(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::rename(from, to)?;
    if let Some(dir) = to.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::File::open(dir)?.sync_all()?;
    }
    Ok(())
}

/// Rename `from` over `to`, the rename on disk before this returns. Windows
/// opens no directory as a file, so the rename itself writes through.
#[cfg(windows)]
fn replace(from: &Path, to: &Path) -> std::io::Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
    };
    let wide = |p: &Path| -> Vec<u16> { p.as_os_str().encode_wide().chain([0]).collect() };
    let (from, to) = (wide(from), wide(to));
    // SAFETY: both are NUL-terminated UTF-16 paths that outlive the call.
    let moved = unsafe {
        MoveFileExW(
            from.as_ptr(),
            to.as_ptr(),
            MOVEFILE_REPLACE_EXISTING | MOVEFILE_WRITE_THROUGH,
        )
    };
    if moved == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// Where a daemon keeps `RE.md` unless told otherwise: beside its checkpoint
/// journal, named after its control endpoint. Two daemons on one host cannot
/// bind one endpoint, so by default they never share a file, and so never
/// each other's `scan_id`. The name escapes the endpoint byte for byte
/// (`%XX`), so two endpoints never name one file.
pub fn default_path(checkpoints: &Path, control: &str) -> PathBuf {
    let mut name = String::from("metadata-");
    for b in control.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_') {
            name.push(char::from(b));
        } else {
            name.push_str(&format!("%{b:02X}"));
        }
    }
    name.push_str(".json");
    checkpoints.with_file_name(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn what_is_saved_loads_back_and_no_file_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let file = MdFile::new(dir.path().join("state").join("md.json"));
        assert!(file.load().unwrap().is_empty());
        let md = HashMap::from([
            ("scan_id".to_owned(), json!(7)),
            ("operator".to_owned(), json!("alice")),
        ]);
        file.save(&md).unwrap();
        assert_eq!(file.load().unwrap(), md);
        let left: Vec<_> = std::fs::read_dir(dir.path().join("state"))
            .unwrap()
            .collect();
        assert_eq!(left.len(), 1, "a temporary file was left behind");
    }

    #[test]
    fn each_control_endpoint_has_its_own_file_beside_the_checkpoints() {
        let ckpt = Path::new("/var/lib/bsrs/checkpoints.jsonl");
        let engine = default_path(ckpt, "tcp://127.0.0.1:60615");
        assert_eq!(
            engine,
            Path::new("/var/lib/bsrs/metadata-tcp%3A%2F%2F127.0.0.1%3A60615.json")
        );
        assert_eq!(engine, default_path(ckpt, "tcp://127.0.0.1:60615"));
        assert_ne!(engine, default_path(ckpt, "tcp://127.0.0.1:63815"));
        // Paths `_` or `/` would fold together stay apart.
        assert_ne!(
            default_path(ckpt, "ipc:///tmp/a:b"),
            default_path(ckpt, "ipc:///tmp/a/b")
        );
    }

    #[test]
    fn a_file_that_is_not_an_object_fails_to_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("md.json");
        std::fs::write(&path, "[1, 2]").unwrap();
        let e = MdFile::new(&path).load().unwrap_err();
        assert!(e.to_string().contains("md.json"), "{e}");
    }
}
