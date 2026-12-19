//! The step panel: the page the Run page shows below a `wait-live` step,
//! in a sandboxed frame, and the data it reads.
//!
//! Core forwards the frame's requests to this server, on the port it names
//! (`SCARAB_ENDPOINT_PORT`), under `/ui/`:
//!
//! - `GET /ui/step.html`, `/ui/app.js`, `/ui/links.js`, `/ui/style.css`
//!   and the fonts under `/ui/fonts/` ([`FONTS`]): the page. The same
//!   bytes for every viewer and Run, built into the binary; core serves
//!   them without a credential, so anyone with the installation id can read
//!   them, and they hold nothing secret.
//! - `GET /ui/api/status`: the view of one wait ([`crate::view`]), for the
//!   wait core names in the `x-scarab-frame-context` header ([`context`]).
//!   While the gate is open it is read from the Argo CD of the connection
//!   the gate chose (through the broker; one read per connection,
//!   Application and image every [`VIEW_CACHE`], however many viewers
//!   poll). Once the gate's state is anything but `open`, it is the
//!   view kept when the gate pass answered the wait, else the last one read
//!   while it was open ([`crate::snapshot`]): never Argo CD's state now. A
//!   wait is named by its Run, gate step and attempt.
//!
//! The page itself never sees the viewer's credential: the frame sends its
//! token to core, and core sends this server only the context.
//!
//! Answers: 200 with the view (and an `error` when Argo CD could not be
//! read, over the last view read); 400 for a missing or bad context; 404
//! when the context names no reached `wait-live` wait.

pub mod context;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use serde_json::{json, Value};
use tokio::sync::watch;

use crate::argo::{application_ref, Application, ApplicationTree, ManagedResources};
use crate::broker::{encode_component, Argo, BrokerError};
use crate::connections::{Connections, Lookup};
use crate::snapshot::{now_ms, Kept, Snapshot, Snapshots, WaitId};
use crate::view::build_view;
use context::{FrameContext, Wait, FRAME_CONTEXT_HEADER};

/// How long one read of an Application answers every viewer of it.
pub const VIEW_CACHE: Duration = Duration::from_secs(4);
/// The most Application reads the cache holds.
const MAX_CACHED: usize = 256;

const STEP_HTML: &str = include_str!("assets/step.html");
const APP_JS: &str = include_str!("assets/app.js");
const LINKS_JS: &str = include_str!("assets/links.js");
const STYLE_CSS: &str = include_str!("assets/style.css");

/// The fonts of Scarab's text styles, served under `/ui/fonts/`: a frame
/// may load fonts only from its own path, so the page cannot use the web
/// UI's. The same files the web UI uses (`@fontsource` 5.2.8, latin);
/// their licence, the SIL Open Font License 1.1, is beside them.
pub const FONTS: [(&str, &[u8]); 3] = [
    (
        "inter-latin-400-normal.woff2",
        include_bytes!("assets/fonts/inter-latin-400-normal.woff2"),
    ),
    (
        "inter-latin-600-normal.woff2",
        include_bytes!("assets/fonts/inter-latin-600-normal.woff2"),
    ),
    (
        "jetbrains-mono-latin-500-normal.woff2",
        include_bytes!("assets/fonts/jetbrains-mono-latin-500-normal.woff2"),
    ),
];

/// What the panel's server shares across requests.
#[derive(Clone)]
pub struct UiState {
    connections: Connections,
    snapshots: Snapshots,
    /// How long one read answers every viewer ([`VIEW_CACHE`]).
    cache_for: Duration,
    cache: Arc<Mutex<ReadCache>>,
}

/// Each `(connection, app, image)` read, and when it was made. Keyed on the
/// connection, so a gate is never answered with another Argo CD's read.
type ReadCache = HashMap<(String, String, String), (Instant, Read)>;

/// One read of an Application for an image: the view, or why there is none.
#[derive(Clone)]
enum Read {
    View(Value),
    Failed(Value),
}

impl UiState {
    pub fn new(connections: Connections, snapshots: Snapshots) -> Self {
        Self {
            connections,
            snapshots,
            cache_for: VIEW_CACHE,
            cache: Arc::default(),
        }
    }

    /// Answer each viewer from one read for `cache_for` instead of
    /// [`VIEW_CACHE`]; zero reads every time.
    pub fn with_view_cache(mut self, cache_for: Duration) -> Self {
        self.cache_for = cache_for;
        self
    }

    /// The view of `app` for `image` in the Argo CD of `connection`, read at
    /// most once per [`VIEW_CACHE`]. A suspended or unknown connection is not
    /// read.
    async fn read(&self, connection: &str, app: &str, image: &str) -> Read {
        let argo = match self.connections.get(connection) {
            Lookup::Ready(argo) => argo,
            Lookup::Suspended => {
                return Read::Failed(
                    json!({ "kind": "connection_suspended", "connection": connection }),
                )
            }
            Lookup::Unknown => {
                return Read::Failed(
                    json!({ "kind": "connection_unknown", "connection": connection }),
                )
            }
        };
        let key = (connection.to_string(), app.to_string(), image.to_string());
        {
            let cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
            if let Some((at, read)) = cache.get(&key) {
                if at.elapsed() < self.cache_for {
                    return read.clone();
                }
            }
        }
        let read = read_view(&argo, app, image).await;
        let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        if cache.len() >= MAX_CACHED {
            cache.retain(|_, (at, _)| at.elapsed() < self.cache_for);
            if cache.len() >= MAX_CACHED {
                cache.clear();
            }
        }
        cache.insert(key, (Instant::now(), read.clone()));
        read
    }
}

/// One `/ui/api/status` answer.
pub struct StatusBody<'a> {
    pub wait: &'a Wait,
    /// The view shown: fresh, kept, or the last one read.
    pub view: Option<&'a Value>,
    /// When `view` was read (Unix ms).
    pub observed_at: Option<i64>,
    /// Which kept view it is, and when it was taken.
    pub kept: Option<(Kept, i64)>,
    /// Why there is no fresh view: `{kind, …}`, or null.
    pub error: Value,
}

impl StatusBody<'_> {
    pub fn to_json(&self) -> Value {
        json!({
            "v": 1,
            "gate": { "state": self.wait.state, "resolved_at": self.wait.resolved_at },
            "app": self.wait.app,
            "image": self.wait.image,
            "observed_at": self.observed_at,
            "kept": self.kept.map(|(k, at)| json!({ "kind": k.as_str(), "taken_at": at })),
            "error": self.error,
            "view": self.view,
        })
    }
}

/// Read the Application, its managed resources and its resource tree, and
/// build the view. A tree that cannot be read leaves the Pods unknown.
async fn read_view(argo: &Argo, app: &str, image: &str) -> Read {
    let Some((namespace, name)) = application_ref(app) else {
        return Read::Failed(json!({ "kind": "bad_app" }));
    };
    let unreachable = |e: BrokerError| {
        Read::Failed(json!({ "kind": "argocd_unreachable", "status": e.status() }))
    };
    let query: Vec<(&str, &str)> = namespace
        .map(|ns| ("appNamespace", ns))
        .into_iter()
        .collect();
    let path = format!("/api/v1/applications/{}", encode_component(name));
    let application: Application = match argo.get(&path, &query).await {
        Ok(a) => a,
        Err(e) => return unreachable(e),
    };
    let managed: ManagedResources =
        match argo.get(&format!("{path}/managed-resources"), &query).await {
            Ok(m) => m,
            Err(e) => return unreachable(e),
        };
    let tree: Option<ApplicationTree> = argo
        .get(&format!("{path}/resource-tree"), &query)
        .await
        .inspect_err(|e| tracing::debug!(error = %e, "argocd: resource tree not read"))
        .ok();
    let view = build_view(&application, &managed, tree.as_ref(), image);
    Read::View(serde_json::to_value(view).unwrap_or(Value::Null))
}

/// The panel's routes.
pub fn router(state: UiState) -> Router {
    page_router()
        .route("/ui/api/status", get(status))
        .fallback(|| async {
            json_response(StatusCode::NOT_FOUND, json!({ "error": "not_found" }))
        })
        .with_state(state)
}

/// The page's files, the same for every wait. [`router`] serves them, and
/// so does the preview (`examples/preview.rs`).
pub fn page_router<S: Clone + Send + Sync + 'static>() -> Router<S> {
    let text = |body: &'static str, content_type: &'static str| {
        get(move |h: HeaderMap| async move { asset(&h, body.as_bytes(), content_type) })
    };
    let mut router = Router::new()
        .route("/ui/step.html", text(STEP_HTML, "text/html; charset=utf-8"))
        .route("/ui/app.js", text(APP_JS, "text/javascript; charset=utf-8"))
        .route(
            "/ui/links.js",
            text(LINKS_JS, "text/javascript; charset=utf-8"),
        )
        .route("/ui/style.css", text(STYLE_CSS, "text/css; charset=utf-8"));
    for (name, body) in FONTS {
        router = router.route(
            &format!("/ui/fonts/{name}"),
            get(move |h: HeaderMap| async move { asset(&h, body, "font/woff2") }),
        );
    }
    router
}

/// Serve the panel on `port` until `stop` turns true.
pub async fn serve(
    port: u16,
    state: UiState,
    mut stop: watch::Receiver<bool>,
) -> Result<(), String> {
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("binding {addr}: {e}"))?;
    tracing::info!(%addr, "argocd: serving the step panel");
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async move {
            while !*stop.borrow() {
                if stop.changed().await.is_err() {
                    break;
                }
            }
        })
        .await
        .map_err(|e| format!("serving {addr}: {e}"))
}

/// A strong ETag of `body`: FNV-1a, 64 bits.
fn etag(body: &[u8]) -> String {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in body {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    format!("\"{h:016x}\"")
}

fn asset(headers: &HeaderMap, body: &'static [u8], content_type: &'static str) -> Response {
    let tag = etag(body);
    let fresh = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|t| t.trim() == tag));
    let mut resp = if fresh {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        (StatusCode::OK, body).into_response()
    };
    let h = resp.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    if let Ok(v) = HeaderValue::from_str(&tag) {
        h.insert(header::ETAG, v);
    }
    resp
}

fn json_response(status: StatusCode, body: Value) -> Response {
    let mut resp = (status, body.to_string()).into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

/// `GET /ui/api/status`.
async fn status(State(state): State<UiState>, headers: HeaderMap) -> Response {
    let ctx = match headers
        .get(FRAME_CONTEXT_HEADER)
        .ok_or_else(|| "no context".to_string())
        .and_then(|v| v.to_str().map_err(|_| "context is not text".to_string()))
        .and_then(FrameContext::decode)
    {
        Ok(ctx) => ctx,
        Err(why) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({ "error": "bad_context", "message": why }),
            )
        }
    };
    let Some(wait) = ctx.wait() else {
        // Inputs core left out for size are not "not reached": say which.
        let omitted = ctx.gate.as_ref().is_some_and(|g| g.inputs_omitted);
        let error = if omitted {
            "inputs_omitted"
        } else {
            "no_inputs"
        };
        return json_response(StatusCode::NOT_FOUND, json!({ "error": error }));
    };
    json_response(StatusCode::OK, answer(&state, &wait).await)
}

/// The body for one wait: a fresh read while the gate is open, else the
/// kept view.
async fn answer(state: &UiState, wait: &Wait) -> Value {
    let body = |view: Option<&Value>,
                observed_at: Option<i64>,
                kept: Option<(Kept, i64)>,
                error: Value| {
        StatusBody {
            wait,
            view,
            observed_at,
            kept,
            error,
        }
        .to_json()
    };
    let kept = |s: &Snapshot, k: Kept| Some((k, s.taken_at));
    let id = WaitId::new(&wait.run, &wait.step, &wait.attempt);

    // The gate is over: the view the gate pass kept when it answered, else
    // the last one read while it was open. While it is open, a view kept
    // at resolution is not shown: core has not recorded that answer yet,
    // and a fresh read says the same.
    if wait.state != "open" {
        if let Some(s) = state.snapshots.resolved(&id).await {
            return body(
                Some(&s.view),
                Some(s.taken_at),
                kept(&s, Kept::AtResolution),
                Value::Null,
            );
        }
        return match state.snapshots.last_seen(&id).await {
            Some(s) => body(
                Some(&s.view),
                Some(s.taken_at),
                kept(&s, Kept::LastSeen),
                Value::Null,
            ),
            None => body(None, None, None, json!({ "kind": "no_snapshot" })),
        };
    }
    match state.read(&wait.connection, &wait.app, &wait.image).await {
        Read::View(view) => {
            state.snapshots.put_last_seen(&id, view.clone());
            body(Some(&view), Some(now_ms()), None, Value::Null)
        }
        Read::Failed(error) => match state.snapshots.last_seen(&id).await {
            Some(s) => body(Some(&s.view), Some(s.taken_at), None, error),
            None => body(None, None, None, error),
        },
    }
}
