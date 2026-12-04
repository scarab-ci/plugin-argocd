//! The step panel without Scarab or Argo CD, for screenshots and for
//! working on the page:
//!
//! ```sh
//! cargo run --example preview            # http://127.0.0.1:8099/
//! cargo run --example preview -- 9000    # another port
//! ```
//!
//! It serves `preview/index.html`, a stand-in for Scarab's Run page that
//! mounts the frame as Scarab does (a sandboxed iframe, the bridge, the
//! theme tokens); the page's files from the binary, as the plugin serves
//! them; and `/ui/api/status` built by the plugin's own view code from
//! fixed Argo CD reads, one set per state. The frame's token names the
//! state (`preview-<state>`), so the switch on the page picks it. The
//! answers carry the headers core sets on a frame (CSP sandbox, CORS).

use std::net::SocketAddr;

use axum::extract::Request;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use serde_json::{json, Value};

use scarab_plugin_argocd::argo::{Application, ApplicationTree, ManagedResources};
use scarab_plugin_argocd::snapshot::{now_ms, Kept};
use scarab_plugin_argocd::ui::context::Wait;
use scarab_plugin_argocd::ui::{argocd_link, page_router, StatusBody};
use scarab_plugin_argocd::view::build_view;

const INDEX: &str = include_str!("../preview/index.html");

const NEW: &str = "registry.example.com/payments-api:9f3c2e1";
const OLD: &str = "registry.example.com/payments-api:7ab01d4";
const SIDECAR: &str = "fluent/fluent-bit:3.1.9";
const REV_NEW: &str = "c7d2f18e4b9a20d6f1c3e5a7b9d0f2e4a6c8b1d3";
const REV_OLD: &str = "a41c09e7f3b2d1c0e9a8b7c6d5e4f3a2b1c0d9e8";
const REPLICAS: usize = 5;

#[tokio::main]
async fn main() {
    let port: u16 = std::env::args()
        .nth(1)
        .and_then(|p| p.parse().ok())
        .unwrap_or(8099);
    let app = Router::new()
        .route("/", get(|| async { axum::response::Html(INDEX) }))
        .merge(
            page_router()
                .route("/ui/api/status", get(status).options(preflight))
                .layer(axum::middleware::from_fn(frame_headers)),
        );
    let addr = SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind");
    println!("step panel preview: http://{addr}/");
    axum::serve(listener, app).await.expect("serve");
}

/// The headers core sets on every frame answer, with `<base>` this
/// server's `/ui/`.
async fn frame_headers(req: Request, next: Next) -> Response {
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .unwrap_or("127.0.0.1")
        .to_string();
    let mut resp = next.run(req).await;
    let base = format!("http://{host}/ui/");
    let csp = format!(
        "sandbox allow-scripts; default-src 'none'; script-src {base}; \
         style-src {base} 'unsafe-inline'; img-src {base} data:; font-src {base}; \
         connect-src {base}; frame-ancestors 'self'; base-uri 'none'; form-action 'none'"
    );
    let h = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&csp) {
        h.insert(header::CONTENT_SECURITY_POLICY, v);
    }
    h.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    h.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    resp
}

async fn preflight() -> Response {
    (
        StatusCode::NO_CONTENT,
        [
            (header::ACCESS_CONTROL_ALLOW_HEADERS, "authorization"),
            (header::ACCESS_CONTROL_ALLOW_METHODS, "GET"),
            (header::ACCESS_CONTROL_MAX_AGE, "600"),
        ],
    )
        .into_response()
}

async fn status(headers: HeaderMap) -> Response {
    let state = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer preview-"))
        .unwrap_or("")
        .to_string();
    if state == "unreachable" {
        return (StatusCode::BAD_GATEWAY, "the plugin did not answer").into_response();
    }
    let Some((gate, reads)) = fixture(&state) else {
        return (StatusCode::UNAUTHORIZED, "unknown preview token").into_response();
    };
    let (application, managed, tree) = reads;
    let view = serde_json::to_value(build_view(&application, &managed, Some(&tree), NEW)).unwrap();
    let now = now_ms();
    let resolved = gate != "open";
    let wait = Wait {
        run: "preview-run".into(),
        step: "preview-step".into(),
        attempt: "preview-attempt".into(),
        state: gate.into(),
        resolved_at: resolved.then_some(now - 2_000),
        app: "payments-api".into(),
        image: NEW.into(),
    };
    let body = StatusBody {
        wait: &wait,
        argocd_url: argocd_link(Some("https://argocd.example.com"), &view),
        view: Some(&view),
        observed_at: Some(if resolved { now - 2_000 } else { now }),
        kept: resolved.then_some((Kept::AtResolution, now - 2_000)),
        error: Value::Null,
    };
    (
        [(header::CONTENT_TYPE, "application/json")],
        body.to_json().to_string(),
    )
        .into_response()
}

/// RFC 3339 (UTC) for `seconds` before now.
fn ago(seconds: i64) -> String {
    let t = now_ms() / 1000 - seconds;
    let (days, secs) = (t.div_euclid(86_400), t.rem_euclid(86_400));
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        secs / 3600,
        (secs / 60) % 60,
        secs % 60
    )
}

fn deployment(image: &str) -> Value {
    json!({
        "apiVersion": "apps/v1", "kind": "Deployment",
        "metadata": { "name": "payments-api", "namespace": "payments" },
        "spec": {
            "replicas": REPLICAS,
            "template": { "spec": { "containers": [
                { "name": "api", "image": image },
                { "name": "log-shipper", "image": SIDECAR }
            ] } }
        }
    })
}

/// A Pod of the tree: `(image, health, message)`.
type Pod = (&'static str, &'static str, Option<&'static str>);

fn tree(pods: &[Pod]) -> ApplicationTree {
    let mut nodes = vec![json!({
        "group": "apps", "kind": "Deployment", "namespace": "payments", "name": "payments-api", "uid": "d"
    })];
    for (image, rs) in [
        (NEW, "payments-api-5d8b9c6f7"),
        (OLD, "payments-api-6f9c8b7d4"),
    ] {
        nodes.push(json!({
            "group": "apps", "kind": "ReplicaSet", "namespace": "payments", "name": rs, "uid": rs,
            "parentRefs": [{ "group": "apps", "kind": "Deployment", "namespace": "payments", "name": "payments-api", "uid": "d" }]
        }));
        for (i, (_, health, message)) in pods.iter().enumerate().filter(|(_, p)| p.0 == image) {
            nodes.push(json!({
                "group": "", "kind": "Pod", "namespace": "payments", "name": format!("{rs}-{i:05}"),
                "uid": format!("{rs}-{i}"),
                "parentRefs": [{ "group": "apps", "kind": "ReplicaSet", "namespace": "payments", "name": rs, "uid": rs }],
                "images": [image, SIDECAR],
                "health": { "status": health, "message": message }
            }));
        }
    }
    serde_json::from_value(json!({ "nodes": nodes })).unwrap()
}

type Reads = (Application, ManagedResources, ApplicationTree);

/// The gate's state and Argo CD's reads for one preview state.
fn fixture(state: &str) -> Option<(&'static str, Reads)> {
    let ready_old: Vec<Pod> = vec![(OLD, "Healthy", None); REPLICAS];
    let (gate, target, live, revision, sync, health, operation, pods): (
        &str,
        &str,
        &str,
        &str,
        &str,
        &str,
        Value,
        Vec<Pod>,
    ) = match state {
        "waiting" => (
            "open",
            OLD,
            OLD,
            REV_OLD,
            "Synced",
            "Healthy",
            Value::Null,
            ready_old,
        ),
        "syncing" => (
            "open",
            NEW,
            OLD,
            REV_NEW,
            "OutOfSync",
            "Healthy",
            json!({
                "phase": "Running", "startedAt": ago(42),
                "operation": { "sync": { "revision": REV_NEW } },
                "syncResult": { "revision": REV_NEW, "resources": [
                    { "group": "batch", "kind": "Job", "namespace": "payments", "name": "db-migrate",
                      "hookType": "PreSync", "hookPhase": "Running", "status": "Synced" }
                ] }
            }),
            ready_old,
        ),
        "progressing" => (
            "open",
            NEW,
            NEW,
            REV_NEW,
            "Synced",
            "Progressing",
            json!({
                "phase": "Running", "startedAt": ago(128), "message": "waiting for healthy state of apps/Deployment/payments-api",
                "operation": { "sync": { "revision": REV_NEW } },
                "syncResult": { "revision": REV_NEW, "resources": [] }
            }),
            vec![
                (NEW, "Healthy", None),
                (NEW, "Healthy", None),
                (NEW, "Healthy", None),
                (NEW, "Progressing", Some("ContainerCreating")),
                (OLD, "Healthy", None),
                (OLD, "Healthy", None),
            ],
        ),
        "live" => (
            "passed",
            NEW,
            NEW,
            REV_NEW,
            "Synced",
            "Healthy",
            json!({
                "phase": "Succeeded", "startedAt": ago(214), "finishedAt": ago(2),
                "operation": { "sync": { "revision": REV_NEW } },
                "syncResult": { "revision": REV_NEW, "resources": [] }
            }),
            vec![(NEW, "Healthy", None); REPLICAS],
        ),
        "sync_failed" => (
            "failed",
            NEW,
            OLD,
            REV_NEW,
            "OutOfSync",
            "Healthy",
            json!({
                "phase": "Failed", "startedAt": ago(90), "finishedAt": ago(2),
                "message": "one or more synchronization tasks completed unsuccessfully",
                "operation": { "sync": { "revision": REV_NEW } },
                "syncResult": { "revision": REV_NEW, "resources": [
                    { "group": "batch", "kind": "Job", "namespace": "payments", "name": "db-migrate",
                      "hookType": "PreSync", "hookPhase": "Failed", "status": "SyncFailed",
                      "message": "Job has reached the specified backoff limit" }
                ] }
            }),
            ready_old,
        ),
        "degraded" => (
            "failed",
            NEW,
            NEW,
            REV_NEW,
            "Synced",
            "Degraded",
            json!({
                "phase": "Succeeded", "startedAt": ago(663), "finishedAt": ago(650),
                "operation": { "sync": { "revision": REV_NEW } },
                "syncResult": { "revision": REV_NEW, "resources": [] }
            }),
            {
                let pull = Some("Back-off pulling image \"registry.example.com/payments-api:9f3c2e1\": not found");
                let mut p = vec![(NEW, "Degraded", pull), (NEW, "Degraded", pull)];
                p.extend(vec![(OLD, "Healthy", None); REPLICAS]);
                p
            },
        ),
        _ => return None,
    };
    let health_message = (health == "Degraded")
        .then_some("Deployment \"payments-api\" exceeded its progress deadline");
    let history: Vec<Value> = [(192, 1), (178, 2), (220, 3), (185, 4), (171, 5)]
        .iter()
        .rev()
        .map(|(took, days)| {
            let end = days * 86_400;
            json!({ "revision": REV_OLD, "deployStartedAt": ago(end + took), "deployedAt": ago(end) })
        })
        .collect();
    let mut status = json!({
        "sync": { "status": sync, "revision": revision },
        "health": { "status": health, "message": health_message },
        "reconciledAt": ago(100),
        "history": history,
        "resources": [{ "group": "apps", "kind": "Deployment", "namespace": "payments", "name": "payments-api",
                        "health": { "status": health, "message": health_message } }]
    });
    if !operation.is_null() {
        status["operationState"] = operation;
    }
    let application: Application = serde_json::from_value(json!({
        "metadata": { "name": "payments-api", "namespace": "argocd", "resourceVersion": "1" },
        "spec": { "project": "payments", "syncPolicy": { "automated": {} } },
        "status": status
    }))
    .unwrap();
    let managed: ManagedResources = serde_json::from_value(json!({ "items": [{
        "group": "apps", "kind": "Deployment", "namespace": "payments", "name": "payments-api",
        "targetState": deployment(target).to_string(),
        "liveState": deployment(live).to_string()
    }] }))
    .unwrap();
    Some((gate, (application, managed, tree(&pods))))
}
