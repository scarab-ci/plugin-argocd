//! A fake of core's broker listener on a 127.0.0.1 port, the one address a
//! Plugin's network reaches. It serves what this plugin calls, answering as
//! core's broker does (`crates/scarab-server/src/broker.rs` and
//! `plugin_gates.rs` in the core repository):
//!
//! - `GET /_scarab/plugin/v1/whoami`: the installation the token maps to,
//!   and the connections bound in its `argocd` slot, sorted by name, each
//!   with whether it is suspended;
//! - the read proxy, `/_scarab/plugin/v1/slots/argocd/connections/<name>/…`:
//!   404 naming the slot for a name not bound, 403 (`suspended`) for a
//!   suspended connection; else checked against `manifest.json`'s read
//!   rules with core's own matcher ([`scarab_plugin::match_read_request`],
//!   403 on a refusal), then forwarded to that connection's fake Argo CD
//!   with the Argo token, which only the broker holds. Every response of
//!   Argo CD's carries `x-scarab-connection: <name>`, and the broker's own
//!   refusals and errors do not. The short route
//!   `/_scarab/plugin/v1/connections/argocd/…` is not served: the plugin
//!   calls the named route for `default` too;
//! - the gate API: `GET /v1/orgs/{org}/gates` lists the open waits (404 for
//!   an org not the installation's), `POST …/release` records the answer
//!   (202), `POST …/note` records the note (204).
//!
//! A broker route takes the broker token (`broker-token-…`), the gate API
//! the `scarab-api` token (`api-token-…`); anything else is 401. A killed
//! installation is 403 on every route, checked on every request. Every
//! request is recorded, whatever its route, so a test can check what the
//! plugin calls against `tests/fixtures/broker_routes.json`.
//!
//! A test can make one Argo path hang, answer late, or answer with an error
//! status, as Argo CD or as the broker itself, and make the gate API refuse
//! one answer.

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value};
use tower::ServiceExt;

use super::fake_argocd::{self, FakeArgo};

pub const ORG: &str = "acme";
pub const INSTALLATION: &str = "argocd-prod";
pub const INSTALLATION_ID: &str = "inst-0001";
/// The Argo token the admin bound: only the broker holds it.
pub const ARGO_TOKEN: &str = "argo-api-token-s3cr3t";
/// The read proxy of connection `name` of the `argocd` slot.
pub fn proxy_prefix(name: &str) -> String {
    format!("/_scarab/plugin/v1/slots/argocd/connections/{name}")
}
/// A token the broker routes accept starts with this.
pub const BROKER_TOKEN_PREFIX: &str = "broker-token-";
/// A token the gate API accepts starts with this.
pub const API_TOKEN_PREFIX: &str = "api-token-";

/// What the fake does with one Argo path instead of forwarding it.
#[derive(Clone)]
pub enum Upstream {
    /// Never answers: the plugin's request timeout ends it.
    Hang,
    /// Answers after this long.
    Delay(Duration),
    /// Argo CD answers this status, with a `Retry-After: 1` on a 429 or 503.
    Status(u16),
    /// The broker answers this status itself, without `x-scarab-connection`.
    BrokerStatus(u16),
}

/// One request, as the broker saw it.
#[derive(Debug, Clone)]
pub struct Seen {
    pub method: String,
    /// The raw path; for a proxied request, the Argo path after the prefix.
    pub path: String,
    pub query: Option<String>,
    pub authorization: Option<String>,
    /// For a proxied request, the connection its path names.
    pub connection: Option<String>,
}

impl Seen {
    pub fn path_and_query(&self) -> String {
        match &self.query {
            Some(q) => format!("{}?{q}", self.path),
            None => self.path.clone(),
        }
    }
}

#[derive(Default)]
pub struct Inner {
    /// The open waits the gate API lists, as core lists them
    /// ([`pending_gate`]).
    pub pending: Vec<Value>,
    pub upstream: HashMap<String, Upstream>,
    /// A status the gate API answers a release of this step key with.
    pub release_status: HashMap<String, u16>,
    pub killed: bool,
    /// The connections bound in the `argocd` slot: each one's fake Argo CD
    /// and whether it is suspended.
    pub connections: BTreeMap<String, Bound>,
    /// Every request, on any route or none.
    pub requests: Vec<Seen>,
    /// Requests to the read proxy that reached a connection's Argo CD
    /// (or its [`Upstream`] stand-in), by Argo path.
    pub proxied: Vec<Seen>,
    /// Requests to the gate API.
    pub api: Vec<Seen>,
    /// `(step key, body)` of every release, accepted or refused.
    pub answers: Vec<(String, Value)>,
    /// `(step key, body)` of every note.
    pub notes: Vec<(String, Value)>,
}

/// One connection the fake broker holds.
#[derive(Clone)]
pub struct Bound {
    argo: Router,
    pub suspended: bool,
}

#[derive(Clone)]
pub struct FakeBroker {
    pub inner: Arc<Mutex<Inner>>,
    pub in_flight: Arc<AtomicUsize>,
    pub most_in_flight: Arc<AtomicUsize>,
}

impl FakeBroker {
    /// The fake with `argo` bound as the connection `default`, listening:
    /// its base URL and itself.
    pub async fn start(argo: &FakeArgo) -> (String, FakeBroker) {
        Self::start_with(&[("default", argo)]).await
    }

    /// The fake with each `(name, argo)` bound as a connection of the
    /// `argocd` slot, listening.
    pub async fn start_with(connections: &[(&str, &FakeArgo)]) -> (String, FakeBroker) {
        let fb = FakeBroker {
            inner: Arc::default(),
            in_flight: Arc::default(),
            most_in_flight: Arc::default(),
        };
        for (name, argo) in connections {
            fb.bind(name, argo);
        }
        let app = Router::new()
            .route("/_scarab/plugin/v1/whoami", get(whoami))
            .route(
                "/_scarab/plugin/v1/slots/{slot}/connections/{name}/{*rest}",
                get(proxy),
            )
            .route("/v1/orgs/{org}/gates", get(list_gates))
            .route("/v1/runs/{id}/gates/{step}/release", post(release))
            .route("/v1/runs/{id}/gates/{step}/note", post(note))
            .fallback(|| async { (StatusCode::NOT_FOUND, "not found") })
            .layer(axum::middleware::from_fn_with_state(fb.clone(), admit))
            .with_state(fb.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (base, fb)
    }

    pub fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// The kill switch: every request from now on is 403.
    pub fn kill(&self) {
        self.lock().killed = true;
    }

    /// Bind connection `name` of the `argocd` slot to `argo`.
    pub fn bind(&self, name: &str, argo: &FakeArgo) {
        self.lock().connections.insert(
            name.to_string(),
            Bound {
                argo: fake_argocd::router(argo.clone()),
                suspended: false,
            },
        );
    }

    /// Suspend (`true`) or resume (`false`) connection `name`.
    pub fn suspend(&self, name: &str, suspended: bool) {
        self.lock()
            .connections
            .get_mut(name)
            .expect("a bound connection")
            .suspended = suspended;
    }

    /// The connection of every proxied request, in order.
    pub fn proxied_connections(&self) -> Vec<String> {
        self.lock()
            .proxied
            .iter()
            .map(|s| s.connection.clone().unwrap_or_default())
            .collect()
    }

    /// The step keys answered, in order.
    pub fn answered_steps(&self) -> Vec<String> {
        self.lock().answers.iter().map(|(s, _)| s.clone()).collect()
    }

    /// The step of every open wait.
    pub fn pending_steps(&self) -> Vec<String> {
        self.lock()
            .pending
            .iter()
            .map(|g| g["step"].as_str().unwrap().to_string())
            .collect()
    }

    /// The Argo path and query of every proxied request.
    pub fn proxied_paths(&self) -> Vec<String> {
        self.lock()
            .proxied
            .iter()
            .map(Seen::path_and_query)
            .collect()
    }
}

/// One open wait that chose connection `connection` of the `argocd` slot, as
/// core lists it.
pub fn pending_gate_on(
    run: &str,
    step: &str,
    key: &str,
    attempt: &str,
    inputs: Value,
    connection: &str,
) -> Value {
    let mut gate = pending_gate(run, step, key, attempt, inputs);
    gate["connections"] = json!({ "argocd": connection });
    gate
}

/// One open wait, in the shape core's pending-gates query lists it
/// (`PendingGateDto`), as a server before named connections lists it: with
/// no `connections`.
pub fn pending_gate(run: &str, step: &str, key: &str, attempt: &str, inputs: Value) -> Value {
    json!({
        "run": run,
        "step": step,
        "key": key,
        "gate": "wait-live",
        "attempt": attempt,
        "waiting_since": 1_000_000,
        "expires_at": 1_600_000,
        "inputs": inputs,
    })
}

/// A file holding `value`, as the kubelet projects a token.
pub fn token_file(name: &str, value: &str) -> PathBuf {
    static N: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "scarab-argocd-test-{}-{name}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::SeqCst)
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("token");
    std::fs::write(&path, format!("{value}\n")).unwrap();
    path
}

fn authorization(headers: &HeaderMap) -> Option<String> {
    headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

fn seen(method: &str, uri: &Uri, headers: &HeaderMap) -> Seen {
    Seen {
        method: method.to_string(),
        path: uri.path().to_string(),
        query: uri.query().map(str::to_string),
        authorization: authorization(headers),
        connection: None,
    }
}

/// Every request: record it, then authenticate it as core does (the token
/// first, 401; then the kill switch, 403).
async fn admit(State(b): State<FakeBroker>, req: Request, next: Next) -> Response {
    let s = seen(req.method().as_str(), req.uri(), req.headers());
    let killed = {
        let mut inner = b.lock();
        inner.requests.push(s.clone());
        inner.killed
    };
    let wanted = if s.path.starts_with("/_scarab/") {
        BROKER_TOKEN_PREFIX
    } else {
        API_TOKEN_PREFIX
    };
    let token_ok = s
        .authorization
        .as_deref()
        .and_then(|a| a.strip_prefix("Bearer "))
        .is_some_and(|t| t.starts_with(wanted) && t.len() > wanted.len());
    if !token_ok {
        return (StatusCode::UNAUTHORIZED, "authentication required").into_response();
    }
    if killed {
        return (
            StatusCode::FORBIDDEN,
            format!("plugin installation `{INSTALLATION}` is killed"),
        )
            .into_response();
    }
    next.run(req).await
}

async fn whoami(State(b): State<FakeBroker>) -> Json<Value> {
    let connections: Vec<Value> = b
        .lock()
        .connections
        .iter()
        .map(|(name, c)| json!({ "name": name, "suspended": c.suspended }))
        .collect();
    Json(json!({
        "installation_id": INSTALLATION_ID,
        "org": ORG,
        "name": INSTALLATION,
        "plugin": "argocd",
        "principal": format!("plugin:{INSTALLATION}"),
        "capabilities": ["use_connection", "resolve_gates"],
        "connections": { "argocd": connections },
    }))
}

/// The `argocd` connection slot of this plugin's manifest.
fn argocd_slot() -> scarab_plugin::ConnectionSlot {
    let manifest: scarab_plugin::PluginManifest =
        serde_json::from_str(include_str!("../../manifest.json")).unwrap();
    manifest
        .connections
        .into_iter()
        .find(|c| c.name == "argocd")
        .expect("manifest.json declares the `argocd` connection")
}

/// Decrements the in-flight count however the handler ends (a client that
/// times out drops it).
struct InFlight(Arc<AtomicUsize>);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

async fn proxy(
    State(b): State<FakeBroker>,
    Path((slot, name, _rest)): Path<(String, String, String)>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let now = b.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
    b.most_in_flight.fetch_max(now, Ordering::SeqCst);
    let _guard = InFlight(b.in_flight.clone());
    let argo_path = uri
        .path()
        .strip_prefix(&proxy_prefix(&name))
        .unwrap_or(uri.path())
        .to_string();
    let (upstream, argo) = {
        let mut inner = b.lock();
        let bound = match inner.connections.get(&name) {
            Some(c) if slot == "argocd" => c.clone(),
            _ => {
                return (
                    StatusCode::NOT_FOUND,
                    format!("slot `{slot}` has no connection `{name}`"),
                )
                    .into_response()
            }
        };
        if bound.suspended {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "error": "suspended", "connection": name })),
            )
                .into_response();
        }
        inner.proxied.push(Seen {
            method: "GET".into(),
            path: argo_path.clone(),
            query: uri.query().map(str::to_string),
            authorization: authorization(&headers),
            connection: Some(name.clone()),
        });
        (inner.upstream.get(&argo_path).cloned(), bound.argo)
    };
    forward(upstream, argo, &name, &argo_path, uri.query()).await
}

/// `resp` as the broker passes on an answer of connection `name`'s Argo CD.
fn from_argo(name: &str, mut resp: Response) -> Response {
    resp.headers_mut()
        .insert("x-scarab-connection", name.parse().unwrap());
    resp
}

/// The read rules, then the connection's Argo CD or the test's stand-in.
async fn forward(
    upstream: Option<Upstream>,
    argo: Router,
    connection: &str,
    argo_path: &str,
    query: Option<&str>,
) -> Response {
    // The manifest's read rules, as core's broker applies them.
    let slot = argocd_slot();
    let matched = match scarab_plugin::match_read_request(&slot, "GET", argo_path, query) {
        Ok(m) => m,
        Err(refusal) => return (StatusCode::FORBIDDEN, refusal.to_string()).into_response(),
    };
    match upstream {
        Some(Upstream::Hang) => return std::future::pending::<Response>().await,
        Some(Upstream::Delay(d)) => tokio::time::sleep(d).await,
        Some(Upstream::Status(s)) => {
            let status = StatusCode::from_u16(s).unwrap();
            let mut resp =
                (status, Json(json!({ "error": format!("upstream {s}") }))).into_response();
            if s == 429 || s == 503 {
                resp.headers_mut()
                    .insert("retry-after", "1".parse().unwrap());
            }
            return from_argo(connection, resp);
        }
        Some(Upstream::BrokerStatus(s)) => {
            let status = StatusCode::from_u16(s).unwrap();
            return (status, Json(json!({ "error": format!("broker {s}") }))).into_response();
        }
        None => {}
    }
    let mut upstream_uri = matched.upstream_path.clone();
    if let Some(q) = &matched.upstream_query {
        upstream_uri.push('?');
        upstream_uri.push_str(q);
    }
    // The broker's own credential, never the plugin's.
    let req = axum::http::Request::builder()
        .uri(upstream_uri)
        .header("authorization", format!("Bearer {ARGO_TOKEN}"))
        .body(Body::empty())
        .unwrap();
    from_argo(connection, argo.oneshot(req).await.unwrap().into_response())
}

async fn list_gates(
    State(b): State<FakeBroker>,
    Path(org): Path<String>,
    uri: Uri,
    headers: HeaderMap,
) -> Response {
    let mut inner = b.lock();
    inner.api.push(seen("GET", &uri, &headers));
    if org != ORG {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    }
    Json(json!({ "gates": inner.pending.clone() })).into_response()
}

async fn release(
    State(b): State<FakeBroker>,
    Path((run, step)): Path<(String, String)>,
    uri: Uri,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let mut inner = b.lock();
    inner.api.push(seen("POST", &uri, &headers));
    inner.answers.push((step.clone(), body));
    if let Some(s) = inner.release_status.get(&step) {
        let status = StatusCode::from_u16(*s).unwrap();
        return (status, "the wait is no longer open").into_response();
    }
    inner
        .pending
        .retain(|g| !(g["run"] == run.as_str() && g["key"] == step.as_str()));
    StatusCode::ACCEPTED.into_response()
}

async fn note(
    State(b): State<FakeBroker>,
    Path((_run, step)): Path<(String, String)>,
    uri: Uri,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> StatusCode {
    let mut inner = b.lock();
    inner.api.push(seen("POST", &uri, &headers));
    inner.notes.push((step, body));
    StatusCode::NO_CONTENT
}
