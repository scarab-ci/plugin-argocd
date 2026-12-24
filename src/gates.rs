//! `wait-live` (ADR-0076 §7): the gate this plugin resolves.
//!
//! A Pipeline waits on it with `invoke: plugin:<installation>/wait-live`,
//! passing the Argo CD Application (`app`) and an image reference (`image`).
//! The plugin asks Scarab for the open waits that name it, reads each
//! Application through the broker's read proxy, and answers:
//!
//! - **pass**, with output `revision` (a multi-source Application's
//!   revisions joined by `,`), when [`assess`] says the Application
//!   is live (synced, healthy, no operation running) and its **target**
//!   manifests render `image` ([`target_images`]): the same checks as the
//!   documented wait Step (ADR-0074 §5);
//! - **fail**, with Argo's reason (at most 1024 bytes, the gate API's
//!   bound), when [`assess`] says Argo has given up (a failed sync of the
//!   current revision, or a rollout past its deadline) while the target
//!   manifests render `image`. A give-up while they render another image is
//!   a sync or rollout of another revision, not this wait's: the wait goes
//!   on, and its note names what Argo CD reports;
//! - nothing otherwise: the wait stays open, and its expiry ends it.
//!
//! A read that fails never fails the wait: the access may be fixed while it
//! waits. The wait's note says what went wrong: at once when Argo CD
//! refused, and after [`FAILED_PASSES_BEFORE_NOTE`] failed passes in a row
//! when the next pass may well succeed.
//!
//! Each wait reads the Argo CD of the connection its Run chose
//! (`connections.argocd`, `default` when the step named none) and no other
//! ([`crate::connections`]). A wait whose connection is suspended is not
//! read and stays open until an org admin resumes it; its note says so,
//! once. A wait that names a connection the last `whoami` does not list is
//! not read either, and a warning is logged: it is never read through
//! another connection.
//!
//! A pass reads each wait's Application, and its managed resources only
//! when the Application changed since the pass that last read them for that
//! wait, or that read is [`PASSES_PER_MANAGED_READ`] passes old. A pass
//! that skips the read reuses only a wait; it never passes or fails a wait
//! on an earlier read.
//!
//! When it passes or fails a wait, it keeps the step panel's view of the
//! Application at that moment ([`crate::snapshot`]), so the panel shows
//! what decided the gate rather than what Argo CD says later. That one read
//! of the resource tree is the only one a pass makes, and its failure never
//! holds an answer up. A wait that closes without the plugin answering it
//! (it expired, a person rejected it, its Run was cancelled) keeps the view
//! of the last read that left it waiting, without the Pods, unless the
//! panel read a newer one.
//!
//! What it knows of Scarab is the gate API's HTTP contract, spelled out here
//! in its own types. It calls that API at the broker's address, the one its
//! network reaches, with its `scarab-api` token, which the kubelet rotates in
//! place: the file is re-read for every request.

use std::path::PathBuf;
use std::time::Duration;

use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::argo::{application_ref, Application, ApplicationTree, ManagedResources};
use crate::assess::{assess, clean_label, clip, Status};
use crate::broker::{encode_component, BrokerError};
use crate::connections::{chosen, Connections, Lookup};
use crate::snapshot::{now_ms, Snapshot, Snapshots, WaitId};
use crate::version::{normalize_image, target_images};
use crate::view::build_view;

/// The gate's name in `manifest.json`.
pub const WAIT_LIVE: &str = "wait-live";
/// The most waits asked for per page.
const PAGE_LIMIT: u32 = 100;
/// How many waits one pass reads from Argo CD at once, so one slow or
/// unreachable Application holds up only its own wait, not the others for
/// its whole request timeout. Each read is two proxied requests in turn
/// (the Application, then its managed resources; a third, the resource
/// tree, once, when the wait is answered), so a pass holds at most
/// this many of the broker's 16 in-flight permits of any one connection,
/// leaving the rest for the reachability check and the step panel. A pass
/// makes at most two requests per wait, so the broker's 600-per-minute
/// budget per connection still caps it.
pub const GATE_READS_AT_ONCE: usize = 4;
/// The most passes one read of a wait's managed resources answers while the
/// wait's Application stays unchanged: the pass that read them and the
/// next three, one minute at the default 15 s gate interval.
///
/// An unchanged Application has the same `metadata.resourceVersion`, so the
/// managed resources it renders should be the same too, and `wait-live`
/// reads only their target manifests, never their live state. But they come
/// from a separate endpoint, read after the Application and not with it, so
/// a read can catch them before Argo CD has stored the comparison the
/// Application reports. The bound limits how long such a read keeps a wait
/// open: without reuse it held the wait for one pass, with it for at most
/// this many.
pub const PASSES_PER_MANAGED_READ: u32 = 4;
/// How many passes in a row must fail to read a wait before its note says
/// so, for a failure that may be gone on the next pass: 45 s at the default
/// 15 s gate interval. One lost read then leaves the usual reason on the Run
/// page instead of replacing it for one pass.
pub const FAILED_PASSES_BEFORE_NOTE: u32 = 3;
/// The longest body read from the gate API.
const MAX_API_BODY_BYTES: usize = 8 * 1024 * 1024;

/// One open wait, as `GET /v1/orgs/{org}/gates?pending=true&releaser=me`
/// lists it.
#[derive(Debug, Clone, Deserialize)]
pub struct PendingGate {
    pub run: String,
    pub step: String,
    /// The step's key, which names it in the release URL. Absent from a
    /// server before step keys.
    #[serde(default)]
    pub key: Option<String>,
    pub gate: String,
    pub attempt: String,
    #[serde(default)]
    pub inputs: Value,
    /// The connection the Run chose in each connection slot. Absent from a
    /// server before named connections, and a slot absent from it, mean
    /// `default`.
    #[serde(default)]
    pub connections: Option<std::collections::BTreeMap<String, String>>,
}

impl PendingGate {
    /// The `argocd` connection this wait reads.
    pub fn connection(&self) -> &str {
        chosen(self.connections.as_ref())
    }
}

#[derive(Debug, Deserialize)]
struct Page {
    gates: Vec<PendingGate>,
    #[serde(default)]
    next: Option<String>,
}

/// What `wait-live` decides about one Application.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Judgement {
    /// Live at the image: release with this revision.
    Pass { revision: String },
    /// Argo gave up: fail with this reason.
    Fail { reason: String },
    /// Not yet; why.
    Wait { why: String },
}

/// `wait-live` on one Application: live AND serving `image`, failed, or not
/// yet. A pure function of what Argo said, so every rule is a table test.
///
/// A give-up (a failed sync of the revision the Application targets, or a
/// rollout past its deadline) fails the wait only when the target manifests
/// render `image`. Otherwise it belongs to another revision: Argo CD has not
/// picked up the commit that names `image` yet, and an earlier commit's
/// failed sync is still the current one. The wait goes on, and says what
/// Argo CD reports.
pub fn judge(app: &Application, managed: &ManagedResources, image: &str) -> Judgement {
    let a = assess(app);
    let images = target_images(managed);
    let wanted = normalize_image(image);
    let rendered = images.iter().any(|i| normalize_image(i) == wanted);
    match a.status {
        Status::Failed if rendered => Judgement::Fail { reason: a.label },
        Status::Failed => Judgement::Wait {
            why: format!(
                "{}; Argo CD reports {}",
                not_rendered(image, &images),
                a.label
            ),
        },
        Status::InProgress => Judgement::Wait { why: a.label },
        Status::Live if rendered => Judgement::Pass {
            revision: synced_revision(app),
        },
        Status::Live => Judgement::Wait {
            why: format!("synced and healthy, but {}", not_rendered(image, &images)),
        },
    }
}

/// Why a wait goes on while the target manifests do not render `image`:
/// what they render instead. A mistyped reference, or one copied from a
/// registry mirror's rewritten name, otherwise waits with no clue.
fn not_rendered(image: &str, images: &std::collections::BTreeSet<String>) -> String {
    let rendered: Vec<&str> = images.iter().map(String::as_str).take(3).collect();
    let more = if images.len() > 3 { ", …" } else { "" };
    format!(
        "its manifests do not render `{image}` yet (they render {}{more})",
        if rendered.is_empty() {
            "no images".to_string()
        } else {
            rendered
                .iter()
                .map(|i| format!("`{i}`"))
                .collect::<Vec<_>>()
                .join(", ")
        }
    )
}

/// The `revision` output: the target revision, or for a multi-source
/// Application (no single `revision`) every source's revision in
/// `spec.sources` order, joined by `,`.
fn synced_revision(app: &Application) -> String {
    let sync = &app.status.sync;
    match sync.revision.as_deref().filter(|r| !r.is_empty()) {
        Some(r) => r.to_string(),
        None => sync.revisions.join(","),
    }
}

/// What a wait's note says while its reads fail.
struct UnreadNote {
    text: String,
    /// Post it on the first failed pass. Otherwise only after
    /// [`FAILED_PASSES_BEFORE_NOTE`] of them in a row.
    at_once: bool,
}

/// The note for a read of `app` through `connection` that ended in `error`.
///
/// Everyone who can see the Run reads it, so it holds the status and never
/// the response's body, which is only logged. Argo CD answers 403 both for
/// an Application the token may not read and for one that does not exist, so
/// the note names both and says of neither that it is so.
fn unread_note(app: &str, connection: &str, error: &BrokerError) -> UnreadNote {
    let app = clean_label(app);
    let (what, at_once) = match error {
        BrokerError::Status {
            status,
            from_upstream: true,
            ..
        } => match *status {
            403 => (
                format!(
                    "Argo CD refused (403) to show Application `{app}` through connection `{connection}`. \
                     Its token may not read it, or there is no Application of that name: \
                     Argo CD answers both the same way."
                ),
                true,
            ),
            401 => (
                format!(
                    "Argo CD did not accept the token of connection `{connection}` (401). \
                     An org admin can bind a new one."
                ),
                true,
            ),
            404 => (
                format!(
                    "Argo CD answered 404 for Application `{app}` through connection `{connection}`."
                ),
                true,
            ),
            other => (
                format!("Argo CD answered {other} through connection `{connection}`."),
                false,
            ),
        },
        // The broker's own 502 and 504 say that Argo CD did not answer it.
        BrokerError::Status {
            status: 502 | 504, ..
        }
        | BrokerError::Token(_)
        | BrokerError::Transport(_)
        | BrokerError::Decode(_) => (
            format!("Argo CD could not be read through connection `{connection}`."),
            false,
        ),
        BrokerError::Status { status, .. } => (
            format!(
                "Scarab did not pass on the read through connection `{connection}` ({status})."
            ),
            false,
        ),
    };
    UnreadNote {
        text: format!("{what} The gate goes on waiting."),
        at_once,
    }
}

/// A client of the gate API, at the broker's address.
#[derive(Clone)]
pub struct GateApi {
    http: reqwest::Client,
    base: String,
    token_file: PathBuf,
    request_timeout: Duration,
    /// The note last posted on each open wait, so a note is posted when the
    /// reason changes, not every pass.
    noted: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<WaitId, String>>>,
    /// How many passes in a row failed to read each open wait, for the
    /// failures whose note is held back ([`FAILED_PASSES_BEFORE_NOTE`]).
    failed_passes: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<WaitId, u32>>>,
    /// Each open wait's last full read that left it waiting.
    /// In memory only: a restarted plugin reads every wait again.
    last_read: std::sync::Arc<std::sync::Mutex<std::collections::HashMap<WaitId, LastRead>>>,
    /// Where the view of an answered wait is kept for the step panel.
    snapshots: Snapshots,
}

/// One wait's last full read (the Application and its managed resources)
/// that left it waiting.
#[derive(Debug, Clone)]
struct LastRead {
    /// The connection it was read through.
    connection: String,
    /// The Application's `metadata.resourceVersion` at that read.
    resource_version: String,
    /// Why it waited.
    why: String,
    /// How many passes since have reused it.
    reused: u32,
    /// The step panel's view of that read, without the Pods: kept for the
    /// panel if the wait closes without the plugin answering it.
    view: Option<Snapshot>,
}

/// The most a gate note may hold (the server's bound).
pub const GATE_NOTE_MAX_BYTES: usize = 1024;
/// The longest fail reason the gate API accepts.
pub const GATE_REASON_MAX_BYTES: usize = 1024;

impl GateApi {
    pub fn new(
        base_url: &str,
        token_file: PathBuf,
        request_timeout: Duration,
    ) -> Result<Self, String> {
        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(concat!("scarab-plugin-argocd/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| format!("http client: {e}"))?;
        Ok(Self {
            http,
            base: base_url.trim_end_matches('/').to_string(),
            token_file,
            request_timeout,
            noted: Default::default(),
            failed_passes: Default::default(),
            last_read: Default::default(),
            snapshots: Snapshots::default(),
        })
    }

    /// Keep the view of each answered wait in `snapshots`, which the step
    /// panel reads.
    pub fn with_snapshots(mut self, snapshots: Snapshots) -> Self {
        self.snapshots = snapshots;
        self
    }

    fn wait_key(gate: &PendingGate) -> WaitId {
        WaitId::new(&gate.run, &gate.step, &gate.attempt)
    }

    /// Post `why` as the note on `gate`'s open wait, unless it is the note
    /// already posted there. The Run page shows it while the gate waits. A
    /// server without the note route (404) is not asked again until the
    /// reason changes; any other failure is tried again next pass.
    pub async fn note_if_changed(&self, gate: &PendingGate, why: &str) -> Result<(), BrokerError> {
        let key = Self::wait_key(gate);
        let note = clip(why, GATE_NOTE_MAX_BYTES);
        if note.is_empty() {
            return Ok(());
        }
        {
            let mut noted = self.noted.lock().unwrap_or_else(|p| p.into_inner());
            if noted.get(&key) == Some(&note) {
                return Ok(());
            }
            noted.insert(key.clone(), note.clone());
        }
        let url = format!(
            "{}/v1/runs/{}/gates/{}/note",
            self.base,
            encode_component(&gate.run),
            encode_component(gate.key.as_deref().unwrap_or(&gate.step))
        );
        let body = json!({ "attempt": gate.attempt, "note": note });
        let sent = self
            .send(
                self.http
                    .post(url)
                    .header(reqwest::header::CONTENT_TYPE, "application/json")
                    .body(body.to_string()),
            )
            .await;
        match sent {
            Ok(_) => Ok(()),
            Err(e) => {
                if e.status() != Some(404) {
                    self.noted
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&key);
                }
                Err(e)
            }
        }
    }

    /// [`GateApi::note_if_changed`], for a pass: a note that cannot be
    /// posted never holds the wait up, so it is only logged.
    async fn note(&self, gate: &PendingGate, why: &str) {
        if let Err(e) = self.note_if_changed(gate, why).await {
            tracing::debug!(error = %e, status = ?e.status(), "argocd: gate note not posted");
        }
    }

    /// One of this pass's reads of `gate`'s `app` ended in `error`: say why
    /// on the Run, now or once enough passes in a row have failed. The wait
    /// stays open for the next pass.
    async fn note_unread(&self, gate: &PendingGate, app: &str, error: &BrokerError) {
        let note = unread_note(app, gate.connection(), error);
        let due = {
            let mut failed = self.failed_passes.lock().unwrap_or_else(|p| p.into_inner());
            let passes = failed.entry(Self::wait_key(gate)).or_insert(0);
            // A refusal's note stays until three later passes in a row fail
            // some other way.
            *passes = if note.at_once {
                0
            } else {
                passes.saturating_add(1)
            };
            note.at_once || *passes >= FAILED_PASSES_BEFORE_NOTE
        };
        if due {
            self.note(gate, &note.text).await;
        }
    }

    /// A pass made every read it needed of `gate`. Not called after the
    /// first read of two: managed resources that fail each time would then
    /// never add up.
    fn reads_completed(&self, gate: &PendingGate) {
        self.failed_passes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&Self::wait_key(gate));
    }

    /// Why `gate` still waits, from its last full read, when `application`
    /// is the Application that read saw and the read has answered fewer than
    /// [`PASSES_PER_MANAGED_READ`] passes; `None` when the pass must read
    /// the managed resources and judge again.
    ///
    /// The key is `metadata.resourceVersion`, which the API server changes
    /// on every write to the Application, its status included: a sync, a
    /// new revision from git (a status change; `metadata.generation` moves
    /// only on a spec edit), a health change, an operation's progress, a
    /// condition, each reconcile's `reconciledAt`. The same version is the
    /// same object, so [`assess`] would say the same; no list of the fields
    /// it reads can fall behind it. An Application without a version is
    /// never reused.
    ///
    /// Only a wait is reused. A pass or a fail always comes from a read made
    /// in the same pass.
    fn reuse_wait(&self, gate: &PendingGate, application: &Application) -> Option<String> {
        let version = &application.metadata.resource_version;
        if version.is_empty() {
            return None;
        }
        let mut last_read = self.last_read.lock().unwrap_or_else(|p| p.into_inner());
        let last = last_read.get_mut(&Self::wait_key(gate))?;
        if last.connection != gate.connection()
            || last.resource_version != *version
            || last.reused + 1 >= PASSES_PER_MANAGED_READ
        {
            return None;
        }
        last.reused += 1;
        // The same Application: the view of that read still holds.
        if let Some(view) = &mut last.view {
            view.taken_at = now_ms();
        }
        Some(last.why.clone())
    }

    /// Keep a full read that left `gate` waiting: why, and the view of it.
    fn remember_wait(
        &self,
        gate: &PendingGate,
        application: &Application,
        why: &str,
        view: Option<Value>,
    ) {
        self.last_read
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(
                Self::wait_key(gate),
                LastRead {
                    connection: gate.connection().to_string(),
                    resource_version: application.metadata.resource_version.clone(),
                    why: why.to_string(),
                    reused: 0,
                    view: view.map(Snapshot::now),
                },
            );
    }

    /// Forget `gate`'s last read once the gate API accepted an answer to
    /// it. Until then it stays: a refused answer (the wait expired, a
    /// person rejected it) leaves the wait to close unanswered, and
    /// `forget_closed_waits` keeps that read's view for the panel. It cannot answer a later pass in place of a read: its
    /// Application version is older, or it has answered all its passes.
    fn forget_read(&self, gate: &PendingGate) {
        self.last_read
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&Self::wait_key(gate));
    }

    /// Forget the notes, failed passes and reads of waits that are no longer
    /// open. A wait with a read here closed without the plugin answering it
    /// (it expired, a person rejected it, its Run was cancelled): keep its
    /// last view for the step panel ([`Snapshots::close`]).
    async fn forget_closed_waits(&self, gates: &[PendingGate]) {
        let open: std::collections::HashSet<WaitId> = gates.iter().map(Self::wait_key).collect();
        self.noted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|k, _| open.contains(k));
        self.failed_passes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|k, _| open.contains(k));
        let mut closed = Vec::new();
        self.last_read
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|k, last| {
                let keep = open.contains(k);
                if !keep {
                    closed.push((k.clone(), last.view.take()));
                }
                keep
            });
        for (id, view) in closed {
            self.snapshots.close(&id, view).await;
        }
    }

    fn token(&self) -> Result<String, BrokerError> {
        let raw = std::fs::read_to_string(&self.token_file)
            .map_err(|e| BrokerError::Token(format!("{}: {e}", self.token_file.display())))?;
        let token = raw.trim().to_string();
        if token.is_empty() {
            return Err(BrokerError::Token(format!(
                "{} is empty",
                self.token_file.display()
            )));
        }
        Ok(token)
    }

    async fn send(&self, req: reqwest::RequestBuilder) -> Result<Vec<u8>, BrokerError> {
        let resp = req
            .bearer_auth(self.token()?)
            .timeout(self.request_timeout)
            .send()
            .await
            .map_err(|e| BrokerError::Transport(e.to_string()))?;
        let status = resp.status();
        if resp
            .content_length()
            .is_some_and(|n| n > MAX_API_BODY_BYTES as u64)
        {
            return Err(BrokerError::Decode("response body too large".into()));
        }
        let bytes = resp
            .bytes()
            .await
            .map_err(|e| BrokerError::Transport(e.to_string()))?;
        if bytes.len() > MAX_API_BODY_BYTES {
            return Err(BrokerError::Decode("response body too large".into()));
        }
        if !status.is_success() {
            return Err(BrokerError::Status {
                status: status.as_u16(),
                // Scarab's own answer, whatever headers it carries.
                from_upstream: false,
                retry_after: None,
                body: String::from_utf8_lossy(&bytes[..bytes.len().min(64 * 1024)]).into_owned(),
            });
        }
        Ok(bytes.to_vec())
    }

    /// Every open wait naming this plugin in `org`, all pages.
    pub async fn pending(&self, org: &str) -> Result<Vec<PendingGate>, BrokerError> {
        let mut out = Vec::new();
        let mut after: Option<String> = None;
        loop {
            let mut url = format!(
                "{}/v1/orgs/{}/gates?pending=true&releaser=me&limit={PAGE_LIMIT}",
                self.base,
                encode_component(org)
            );
            if let Some(a) = &after {
                url.push_str(&format!("&after={}", encode_component(a)));
            }
            let bytes = self.send(self.http.get(url)).await?;
            let page: Page =
                serde_json::from_slice(&bytes).map_err(|e| BrokerError::Decode(e.to_string()))?;
            out.extend(page.gates);
            match page.next {
                Some(n) => after = Some(n),
                None => return Ok(out),
            }
        }
    }

    /// Answer `gate`'s wait: release with `outputs`, or fail with `reason`.
    pub async fn answer(&self, gate: &PendingGate, verdict: &Judgement) -> Result<(), BrokerError> {
        let body = match verdict {
            Judgement::Pass { revision } => json!({
                "attempt": gate.attempt,
                "passed": true,
                "outputs": { "revision": revision },
            }),
            Judgement::Fail { reason } => json!({
                "attempt": gate.attempt,
                "passed": false,
                "reason": clip(reason, GATE_REASON_MAX_BYTES),
            }),
            Judgement::Wait { .. } => return Ok(()),
        };
        let url = format!(
            "{}/v1/runs/{}/gates/{}/release",
            self.base,
            encode_component(&gate.run),
            encode_component(gate.key.as_deref().unwrap_or(&gate.step))
        );
        self.send(
            self.http
                .post(url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.to_string()),
        )
        .await
        .map(|_| ())
    }
}

/// What one pass did with each wait.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize)]
pub struct PassReport {
    pub released: Vec<String>,
    pub failed: Vec<String>,
    pub waiting: Vec<String>,
    /// Why each wait in `waiting` is not answered yet, by the same key.
    /// It is also the wait's note on the Run page
    /// ([`GateApi::note_if_changed`]), and is logged when it changes.
    pub waiting_why: std::collections::BTreeMap<String, String>,
    /// Waits not answered this pass: an input missing, Argo unreadable, or
    /// the answer refused. Logged and tried again next pass. The note of a
    /// wait Argo CD was not read for says why, without the response's body.
    pub errors: Vec<String>,
    /// Waits not read this pass because their connection is suspended or
    /// not bound, by the same key as `waiting_why`, with why. Logged when
    /// the reason changes; read again once the connection is listed and not
    /// suspended.
    pub held: std::collections::BTreeMap<String, String>,
}

/// The `app` and `image` inputs of a `wait-live` wait.
fn inputs(gate: &PendingGate) -> Option<(&str, &str)> {
    Some((
        gate.inputs.get("app")?.as_str()?,
        gate.inputs.get("image")?.as_str()?,
    ))
}

/// What one pass did with one wait.
enum Outcome {
    /// Not a `wait-live` wait: left alone.
    Skipped,
    Released,
    Failed,
    Waiting(String),
    /// Not read: its connection is suspended or not bound.
    Held(String),
    Error(String),
}

/// One pass: answer every open `wait-live` wait in `org` that Argo has
/// decided. A wait for a gate this plugin does not know is left alone.
///
/// Up to [`GATE_READS_AT_ONCE`] waits are read and answered at once; the
/// report lists them in the order the gate API listed them, whatever order
/// their reads finished in.
///
/// Waits are read through `connections` as the last
/// [`Connections::refresh`] left them; [`crate::standby::gates_once`]
/// refreshes them first.
pub async fn resolve_pass(
    connections: &Connections,
    api: &GateApi,
    org: &str,
) -> Result<PassReport, BrokerError> {
    let gates = api.pending(org).await?;
    // By index: a closure over `&PendingGate` makes the future fail
    // `Send` under `tokio::spawn` (rustc's higher-ranked lifetime limit).
    let mut outcomes: Vec<(usize, Outcome)> = stream::iter(0..gates.len())
        .map(|i| {
            let gate = &gates[i];
            async move { (i, resolve_one(connections, api, gate).await) }
        })
        .buffer_unordered(GATE_READS_AT_ONCE)
        .collect()
        .await;
    outcomes.sort_by_key(|(i, _)| *i);
    api.forget_closed_waits(&gates).await;
    let mut report = PassReport::default();
    for (i, outcome) in outcomes {
        let gate = &gates[i];
        let key = format!("{}/{}", gate.run, gate.step);
        match outcome {
            Outcome::Skipped => {}
            Outcome::Released => report.released.push(key),
            Outcome::Failed => report.failed.push(key),
            Outcome::Waiting(why) => {
                report.waiting_why.insert(key.clone(), why);
                report.waiting.push(key);
            }
            Outcome::Held(why) => {
                report.held.insert(key, why);
            }
            Outcome::Error(e) => report.errors.push(format!("{key}: {e}")),
        }
    }
    Ok(report)
}

/// Read one wait's Application through its connection, and its managed
/// resources unless the last read of them still answers
/// ([`GateApi::reuse_wait`]), and answer it.
async fn resolve_one(connections: &Connections, api: &GateApi, gate: &PendingGate) -> Outcome {
    if gate.gate != WAIT_LIVE {
        return Outcome::Skipped;
    }
    let connection = gate.connection();
    let argo = match connections.get(connection) {
        Lookup::Ready(argo) => argo,
        Lookup::Suspended => {
            let why = format!(
                "the Argo CD connection `{connection}` is suspended; the wait is read again once an org admin resumes it"
            );
            // Once per reason, as every note: the Run page says why the
            // wait does not move.
            api.note(gate, &why).await;
            return Outcome::Held(why);
        }
        Lookup::Unknown => {
            return Outcome::Held(format!(
                "the installation has no Argo CD connection `{connection}`"
            ))
        }
    };
    let Some((app, image)) = inputs(gate) else {
        return Outcome::Error("no `app` or `image` input".into());
    };
    let Some((namespace, name)) = application_ref(app) else {
        // No Application to read, so no view is kept. While the gate is
        // open the panel says the `app` input is not an Application name;
        // once this fail is recorded, it says it kept no view.
        let verdict = Judgement::Fail {
            reason: format!("`app` {app:?} is not an Argo CD Application name"),
        };
        return match api.answer(gate, &verdict).await {
            Ok(()) => Outcome::Failed,
            Err(e) => Outcome::Error(format!("answering: {e}")),
        };
    };
    let query: Vec<(&str, &str)> = namespace
        .map(|ns| ("appNamespace", ns))
        .into_iter()
        .collect();
    let path = format!("/api/v1/applications/{}", encode_component(name));
    let application: Application = match argo.get(&path, &query).await {
        Ok(a) => a,
        Err(e) => {
            api.note_unread(gate, app, &e).await;
            return Outcome::Error(format!("reading `{app}`: {e}"));
        }
    };
    let (verdict, managed) = match api.reuse_wait(gate, &application) {
        Some(why) => (Judgement::Wait { why }, None),
        None => {
            let managed: ManagedResources =
                match argo.get(&format!("{path}/managed-resources"), &query).await {
                    Ok(m) => m,
                    Err(e) => {
                        api.note_unread(gate, app, &e).await;
                        return Outcome::Error(format!("reading `{app}`: {e}"));
                    }
                };
            let verdict = judge(&application, &managed, image);
            if let Judgement::Wait { why } = &verdict {
                let view =
                    serde_json::to_value(build_view(&application, &managed, None, image)).ok();
                api.remember_wait(gate, &application, why, view);
            }
            (verdict, Some(managed))
        }
    };
    api.reads_completed(gate);
    if let Err(e) = api.answer(gate, &verdict).await {
        return Outcome::Error(format!("answering: {e}"));
    }
    if !matches!(verdict, Judgement::Wait { .. }) {
        api.forget_read(gate);
    }
    // A pass or a fail always comes from a read in this pass.
    if let (Judgement::Pass { .. } | Judgement::Fail { .. }, Some(managed)) = (&verdict, &managed) {
        let id = GateApi::wait_key(gate);
        // Kept at once without the Pods, so a panel that asks while the
        // tree is read already gets the view at resolution; then again with
        // them.
        if let Ok(view) = serde_json::to_value(build_view(&application, managed, None, image)) {
            api.snapshots.put_resolved(&id, view).await;
        }
        let tree: Option<ApplicationTree> = argo
            .get(&format!("{path}/resource-tree"), &query)
            .await
            .inspect_err(|e| tracing::debug!(error = %e, "argocd: resource tree not read"))
            .ok();
        if let Some(tree) = tree {
            let view = build_view(&application, managed, Some(&tree), image);
            if let Ok(view) = serde_json::to_value(view) {
                api.snapshots.put_resolved(&id, view).await;
            }
        }
    }
    match verdict {
        Judgement::Pass { .. } => Outcome::Released,
        Judgement::Fail { .. } => Outcome::Failed,
        Judgement::Wait { why } => {
            api.note(gate, &why).await;
            Outcome::Waiting(why)
        }
    }
}
