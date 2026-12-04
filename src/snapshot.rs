//! What the step panel shows once its gate has resolved: the view the
//! plugin kept, never Argo CD's state now, which may have moved on.
//!
//! Each kept view belongs to one wait: the Run, the gate step and the
//! attempt ([`WaitId`]). The step is part of it because attempt ids count
//! per step, so two `wait-live` steps of one Run can both wait in attempt
//! `a1`.
//!
//! Two kinds:
//!
//! - **at resolution**: the view the gate pass took when it passed or
//!   failed the wait ([`Snapshots::put_resolved`]).
//! - **last seen**: the last view read while the wait was open. The panel
//!   keeps the one it reads ([`Snapshots::put_last_seen`]). When a wait
//!   closes without the plugin answering it (it expired, a person rejected
//!   it, the Run was cancelled), the gate pass keeps the newer of that one
//!   and its own last read of the wait ([`Snapshots::close`]). The gate
//!   pass's read has no Pods: it does not read the resource tree.
//!
//! Both kinds are kept in memory and, once the wait is over, in the
//! storage directory when the installation has some, so a restarted plugin
//! still has them. A file is named by the SHA-256 of the wait's ids, so no
//! id can name another path and no name is too long. Files are written,
//! pruned and read on tokio's blocking threads, never on an async worker,
//! and never under the lock.
//!
//! Each kind keeps at most [`MAX_KEPT`] waits in memory, and the directory
//! at most [`MAX_KEPT_ON_DISK`] files: the oldest go first.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use serde_json::Value;
use sha2::{Digest, Sha256};

/// Waits kept in memory, per kind.
pub const MAX_KEPT: usize = 512;
/// Files kept in the storage directory.
pub const MAX_KEPT_ON_DISK: usize = 2000;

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

    /// The file name prefix of this kind.
    fn prefix(self) -> &'static str {
        match self {
            Kept::AtResolution => "r",
            Kept::LastSeen => "s",
        }
    }
}

/// One wait, as the snapshots know it: the SHA-256 (hex) of its Run, gate
/// step and attempt ids.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WaitId(String);

impl WaitId {
    pub fn new(run: &str, step: &str, attempt: &str) -> Self {
        let mut h = Sha256::new();
        // Each id with its length first, so no two triples hash the same
        // input.
        for id in [run, step, attempt] {
            h.update((id.len() as u64).to_be_bytes());
            h.update(id.as_bytes());
        }
        WaitId(
            h.finalize()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect::<String>(),
        )
    }
}

/// One kept view and when it was taken (Unix ms).
#[derive(Debug, Clone, PartialEq)]
pub struct Snapshot {
    pub taken_at: i64,
    pub view: Value,
}

impl Snapshot {
    /// `view`, taken now.
    pub fn now(view: Value) -> Self {
        Self {
            taken_at: now_ms(),
            view,
        }
    }
}

#[derive(Default)]
struct Bounded {
    map: HashMap<WaitId, Snapshot>,
    order: VecDeque<WaitId>,
}

impl Bounded {
    fn put(&mut self, id: WaitId, snapshot: Snapshot) {
        if self.map.insert(id.clone(), snapshot).is_none() {
            self.order.push_back(id);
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

impl Inner {
    fn of(&mut self, kind: Kept) -> &mut Bounded {
        match kind {
            Kept::AtResolution => &mut self.resolved,
            Kept::LastSeen => &mut self.last_seen,
        }
    }
}

/// The kept views. Cheap to clone; clones share them.
#[derive(Clone, Default)]
pub struct Snapshots {
    inner: Arc<Mutex<Inner>>,
    /// Where the views of closed waits are also written, when the
    /// installation has storage.
    dir: Option<PathBuf>,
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

    /// The file of a wait's view of `kind`.
    fn file(&self, kind: Kept, id: &WaitId) -> Option<PathBuf> {
        let dir = self.dir.as_ref()?;
        Some(dir.join(format!("{}-{}.json", kind.prefix(), id.0)))
    }

    /// Keep `snapshot` as `id`'s view of `kind`, in memory and on disk.
    /// The write is awaited, so two views of one wait land in the order
    /// they were kept.
    async fn keep(&self, kind: Kept, id: &WaitId, snapshot: Snapshot) {
        if let Some(path) = self.file(kind, id) {
            let shown = path.display().to_string();
            let on_disk = snapshot.clone();
            let written = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
                write_file(&path, &on_disk)?;
                if let Some(dir) = path.parent() {
                    prune(dir);
                }
                Ok(())
            })
            .await;
            match written {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, path = %shown, "argocd: snapshot not written")
                }
                Err(e) => {
                    tracing::warn!(error = %e, path = %shown, "argocd: snapshot not written")
                }
            }
        }
        self.lock().of(kind).put(id.clone(), snapshot);
    }

    /// `id`'s view of `kind`: from memory, else from the storage directory.
    async fn get(&self, kind: Kept, id: &WaitId) -> Option<Snapshot> {
        let cached = self.lock().of(kind).map.get(id).cloned();
        if cached.is_some() {
            return cached;
        }
        let path = self.file(kind, id)?;
        let snapshot = tokio::task::spawn_blocking(move || read_file(&path))
            .await
            .ok()
            .flatten()?;
        self.lock().of(kind).put(id.clone(), snapshot.clone());
        Some(snapshot)
    }

    /// Keep the view the gate pass took when it answered the wait.
    pub async fn put_resolved(&self, id: &WaitId, view: Value) {
        self.keep(Kept::AtResolution, id, Snapshot::now(view)).await;
    }

    /// Keep the last view the panel read while the wait was open. In
    /// memory only, until the wait closes ([`Snapshots::close`]).
    pub fn put_last_seen(&self, id: &WaitId, view: Value) {
        self.lock().last_seen.put(id.clone(), Snapshot::now(view));
    }

    /// The wait closed without the plugin answering it: keep its last view
    /// on disk. That is the newer of the panel's last read and `fallback`
    /// (the gate pass's last read of it), by when each was read; the
    /// panel's on a tie. Nothing when there is neither.
    pub async fn close(&self, id: &WaitId, fallback: Option<Snapshot>) {
        let seen = self.lock().last_seen.map.get(id).cloned();
        let newest = match (seen, fallback) {
            (Some(s), Some(f)) if f.taken_at > s.taken_at => f,
            (Some(s), _) => s,
            (None, Some(f)) => f,
            (None, None) => return,
        };
        self.keep(Kept::LastSeen, id, newest).await;
    }

    /// The view taken when the wait was answered.
    pub async fn resolved(&self, id: &WaitId) -> Option<Snapshot> {
        self.get(Kept::AtResolution, id).await
    }

    /// The last view read while the wait was open.
    pub async fn last_seen(&self, id: &WaitId) -> Option<Snapshot> {
        self.get(Kept::LastSeen, id).await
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

/// A file this module writes: `r-` or `s-`, 64 hex digits, `.json`.
fn is_ours(name: &str) -> bool {
    let Some(hash) = name
        .strip_prefix("r-")
        .or_else(|| name.strip_prefix("s-"))
        .and_then(|n| n.strip_suffix(".json"))
    else {
        return false;
    };
    hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Delete the oldest files of `dir` past [`MAX_KEPT_ON_DISK`], and the
/// `.json` files of an older naming (Run and attempt hex-encoded), which
/// nothing reads any more.
fn prune(dir: &Path) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    let mut files: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
    for e in entries.filter_map(Result::ok) {
        let path = e.path();
        if path.extension().is_none_or(|x| x != "json") {
            continue;
        }
        let ours = path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(is_ours);
        if !ours {
            let _ = std::fs::remove_file(&path);
            continue;
        }
        if let Some(modified) = e.metadata().ok().and_then(|m| m.modified().ok()) {
            files.push((modified, path));
        }
    }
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

    fn temp_dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("scarab-argocd-snap-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn a_view_at_resolution_outlives_the_process_when_there_is_storage() {
        let dir = temp_dir("resolved");
        let wait = WaitId::new("../run", "deploy/live", "a/1");
        let first = Snapshots::new(Some(dir.clone()));
        first
            .put_resolved(&wait, serde_json::json!({ "phase": "live" }))
            .await;
        let restarted = Snapshots::new(Some(dir.clone()));
        let kept = restarted
            .resolved(&wait)
            .await
            .expect("read back from disk");
        assert_eq!(kept.view["phase"], "live");
        assert!(restarted
            .resolved(&WaitId::new("../run", "deploy/live", "a/2"))
            .await
            .is_none());
        assert!(restarted.last_seen(&wait).await.is_none());
        for e in std::fs::read_dir(&dir).unwrap() {
            let name = e.unwrap().file_name().into_string().unwrap();
            assert!(is_ours(&name), "{name}");
        }
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn two_steps_of_one_run_in_the_same_attempt_are_two_waits() {
        let s = Snapshots::new(None);
        let api = WaitId::new("r1", "api", "a1");
        let web = WaitId::new("r1", "web", "a1");
        assert_ne!(api, web);
        s.put_resolved(&api, serde_json::json!({ "app_name": "api" }))
            .await;
        s.put_resolved(&web, serde_json::json!({ "app_name": "web" }))
            .await;
        assert_eq!(s.resolved(&api).await.unwrap().view["app_name"], "api");
        assert_eq!(s.resolved(&web).await.unwrap().view["app_name"], "web");
        // The lengths keep the ids apart: no shift of a byte between them
        // names the same wait.
        assert_ne!(WaitId::new("r1a", "b", "c"), WaitId::new("r1", "ab", "c"));
    }

    #[tokio::test]
    async fn a_long_id_still_names_a_short_file() {
        let dir = temp_dir("long");
        let s = Snapshots::new(Some(dir.clone()));
        let long = "x".repeat(4096);
        let wait = WaitId::new(&long, &long, &long);
        s.put_resolved(&wait, Value::Null).await;
        let names: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(names.len(), 1, "{names:?}");
        assert!(names[0].len() < 80, "{names:?}");
        assert!(Snapshots::new(Some(dir.clone()))
            .resolved(&wait)
            .await
            .is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_closed_wait_keeps_the_newer_of_the_panels_view_and_the_gate_pass_read() {
        let dir = temp_dir("closed");
        let s = Snapshots::new(Some(dir.clone()));
        let gate_pass = |taken_at: i64| Snapshot {
            taken_at,
            view: serde_json::json!({ "from": "gate pass", "pods_known": false }),
        };
        // The gate pass read after the panel: its view is kept, though the
        // panel's has the Pods.
        let older_panel = WaitId::new("r", "s", "a1");
        s.put_last_seen(
            &older_panel,
            serde_json::json!({ "from": "panel", "pods_known": true }),
        );
        s.close(&older_panel, Some(gate_pass(now_ms() + 1_000)))
            .await;
        // The panel read after the gate pass: the panel's.
        let newer_panel = WaitId::new("r", "s", "a2");
        s.put_last_seen(
            &newer_panel,
            serde_json::json!({ "from": "panel", "pods_known": true }),
        );
        s.close(&newer_panel, Some(gate_pass(now_ms() - 1_000)))
            .await;
        let never_read = WaitId::new("r", "s", "a3");
        s.close(&never_read, Some(gate_pass(now_ms()))).await;
        s.close(&WaitId::new("r", "s", "a4"), None).await;

        let restarted = Snapshots::new(Some(dir.clone()));
        for (id, from) in [
            (&older_panel, "gate pass"),
            (&newer_panel, "panel"),
            (&never_read, "gate pass"),
        ] {
            assert_eq!(restarted.last_seen(id).await.unwrap().view["from"], from);
        }
        assert!(restarted
            .last_seen(&WaitId::new("r", "s", "a4"))
            .await
            .is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn prune_removes_files_of_the_older_naming() {
        let dir = temp_dir("legacy");
        std::fs::write(dir.join("7231-6131.json"), "{}").unwrap();
        let s = Snapshots::new(Some(dir.clone()));
        s.put_resolved(&WaitId::new("r", "s", "a"), Value::Null)
            .await;
        let names: Vec<String> = std::fs::read_dir(&dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        assert_eq!(names.len(), 1, "{names:?}");
        assert!(is_ours(&names[0]), "{names:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn memory_keeps_the_newest_waits() {
        let s = Snapshots::new(None);
        for i in 0..MAX_KEPT + 3 {
            s.put_last_seen(&WaitId::new("r", "s", &i.to_string()), Value::Null);
        }
        assert!(s.last_seen(&WaitId::new("r", "s", "0")).await.is_none());
        assert!(s
            .last_seen(&WaitId::new("r", "s", &(MAX_KEPT + 2).to_string()))
            .await
            .is_some());
    }
}
