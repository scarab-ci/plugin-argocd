//! What the step panel shows once its gate has resolved: the view the
//! plugin kept, never Argo CD's state now, which may have moved on.
//!
//! Two kinds, both keyed by the wait (Run and attempt):
//!
//! - **at resolution**: the view the gate pass took when it passed or
//!   failed the wait ([`Snapshots::put_resolved`]). Kept in memory and,
//!   when the installation has storage, in its directory, so a restarted
//!   plugin still has it.
//! - **last seen**: the last view the panel read while the wait was open
//!   ([`Snapshots::put_last_seen`]), in memory only. A wait the plugin did
//!   not resolve (it expired, or a person rejected it) has only this one.
//!
//! Each kind keeps at most [`MAX_KEPT`] waits in memory, and the directory
//! at most [`MAX_KEPT_ON_DISK`] files: the oldest go first.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde_json::Value;

/// Waits kept in memory, per kind.
pub const MAX_KEPT: usize = 512;
/// Files kept in the storage directory.
pub const MAX_KEPT_ON_DISK: usize = 2000;
/// The longest Run or attempt id kept on disk; a longer one is kept in
/// memory only.
const MAX_ID_BYTES: usize = 120;

/// Which snapshot an answer is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kept {
    AtResolution,
    LastSeen,
}

impl Kept {
    pub fn as_str(self) -> &'static str {
        match self {
            Kept::AtResolution => "at_resolution",
            Kept::LastSeen => "last_seen",
        }
    }
}

/// One kept view and when it was taken (Unix ms).
#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    pub taken_at: i64,
    pub view: Value,
}

#[derive(Default)]
struct Bounded {
    map: HashMap<String, Snapshot>,
    order: VecDeque<String>,
}

impl Bounded {
    fn put(&mut self, key: String, snapshot: Snapshot) {
        if self.map.insert(key.clone(), snapshot).is_none() {
            self.order.push_back(key);
        }
        while self.order.len() > MAX_KEPT {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            }
        }
    }
}

#[derive(Default)]
struct Inner {
    resolved: Bounded,
    last_seen: Bounded,
}

/// The kept views. Cheap to clone; clones share them.
#[derive(Clone, Default)]
pub struct Snapshots {
    inner: Arc<Mutex<Inner>>,
    /// Where views at resolution are also written, when the installation
    /// has storage.
    dir: Option<PathBuf>,
}

fn key(run: &str, attempt: &str) -> String {
    format!("{run}\u{0}{attempt}")
}

fn hex(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}

/// Unix ms now.
pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl Snapshots {
    /// Kept in memory, and under `dir` when it is set.
    pub fn new(dir: Option<PathBuf>) -> Self {
        Self {
            inner: Arc::default(),
            dir,
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The file of a wait's view at resolution: the ids hex-encoded, so no
    /// id can name another path.
    fn file(&self, run: &str, attempt: &str) -> Option<PathBuf> {
        if run.len() > MAX_ID_BYTES || attempt.len() > MAX_ID_BYTES {
            return None;
        }
        let dir = self.dir.as_ref()?;
        Some(dir.join(format!("{}-{}.json", hex(run), hex(attempt))))
    }

    /// Keep the view the gate pass took when it answered the wait.
    pub fn put_resolved(&self, run: &str, attempt: &str, view: Value) {
        let snapshot = Snapshot {
            taken_at: now_ms(),
            view,
        };
        if let Some(path) = self.file(run, attempt) {
            if let Err(e) = write_file(&path, &snapshot) {
                tracing::warn!(error = %e, path = %path.display(), "argocd: snapshot not written");
            } else if let Some(dir) = path.parent() {
                prune(dir);
            }
        }
        self.lock().resolved.put(key(run, attempt), snapshot);
    }

    /// Keep the last view read while the wait was open.
    pub fn put_last_seen(&self, run: &str, attempt: &str, view: Value) {
        let snapshot = Snapshot {
            taken_at: now_ms(),
            view,
        };
        self.lock().last_seen.put(key(run, attempt), snapshot);
    }

    /// The view taken when the wait was answered: from memory, else from
    /// the storage directory.
    pub fn resolved(&self, run: &str, attempt: &str) -> Option<Snapshot> {
        if let Some(s) = self.lock().resolved.map.get(&key(run, attempt)) {
            return Some(s.clone());
        }
        let snapshot = read_file(&self.file(run, attempt)?)?;
        self.lock()
            .resolved
            .put(key(run, attempt), snapshot.clone());
        Some(snapshot)
    }

    /// The last view read while the wait was open.
    pub fn last_seen(&self, run: &str, attempt: &str) -> Option<Snapshot> {
        self.lock().last_seen.map.get(&key(run, attempt)).cloned()
    }
}

fn write_file(path: &Path, snapshot: &Snapshot) -> std::io::Result<()> {
    let body = serde_json::json!({ "taken_at": snapshot.taken_at, "view": snapshot.view });
    let tmp = path.with_extension("json.tmp");
    std::fs::write(&tmp, body.to_string())?;
    std::fs::rename(&tmp, path)
}

fn read_file(path: &Path) -> Option<Snapshot> {
    let raw = std::fs::read(path).ok()?;
    let v: Value = serde_json::from_slice(&raw).ok()?;
    Some(Snapshot {
        taken_at: v.get("taken_at")?.as_i64()?,
        view: v.get("view")?.clone(),
    })
}

/// Delete the oldest files of `dir` past [`MAX_KEPT_ON_DISK`].
fn prune(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut files: Vec<(std::time::SystemTime, PathBuf)> = entries
        .filter_map(Result::ok)
        .filter(|e| e.path().extension().is_some_and(|x| x == "json"))
        .filter_map(|e| Some((e.metadata().ok()?.modified().ok()?, e.path())))
        .collect();
    if files.len() <= MAX_KEPT_ON_DISK {
        return;
    }
    files.sort();
    for (_, path) in files.iter().take(files.len() - MAX_KEPT_ON_DISK) {
        let _ = std::fs::remove_file(path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_view_at_resolution_outlives_the_process_when_there_is_storage() {
        let dir = std::env::temp_dir().join(format!("scarab-argocd-snap-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let first = Snapshots::new(Some(dir.clone()));
        first.put_resolved("../run", "a/1", serde_json::json!({ "phase": "live" }));
        let restarted = Snapshots::new(Some(dir.clone()));
        let kept = restarted
            .resolved("../run", "a/1")
            .expect("read back from disk");
        assert_eq!(kept.view["phase"], "live");
        assert!(restarted.resolved("../run", "a/2").is_none());
        assert!(restarted.last_seen("../run", "a/1").is_none());
        for e in std::fs::read_dir(&dir).unwrap() {
            let name = e.unwrap().file_name().into_string().unwrap();
            assert!(!name.contains('/') && !name.contains(".."), "{name}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn memory_keeps_the_newest_waits() {
        let s = Snapshots::new(None);
        for i in 0..MAX_KEPT + 3 {
            s.put_last_seen("r", &i.to_string(), Value::Null);
        }
        assert!(s.last_seen("r", "0").is_none());
        assert!(s.last_seen("r", &(MAX_KEPT + 2).to_string()).is_some());
    }
}
