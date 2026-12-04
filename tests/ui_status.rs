//! The step panel's server (`scarab_plugin_argocd::ui`) against the fake
//! broker in front of the fake Argo CD: what `/ui/api/status` answers for
//! the context core sends, in each state the panel draws; that a gate in
//! any state but `open` answers the view kept for its wait (Run, step and
//! attempt), never Argo CD now; and what it refuses. Core's own tests cover
//! the frame routes in front of it.

mod support;

use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine;
use serde_json::{json, Value};
use tower::ServiceExt;

use scarab_plugin_argocd::broker::Broker;
use scarab_plugin_argocd::gates::GateApi;
use scarab_plugin_argocd::snapshot::Snapshots;
use scarab_plugin_argocd::standby;
use scarab_plugin_argocd::ui::{self, UiState};
use support::fake_argocd::{FakeAppSpec, FakeArgo, FakeHookResult, FakeOperation, FakePod};
use support::fake_broker::{pending_gate, token_file, FakeBroker, Upstream, ARGO_TOKEN};

const RUN: &str = "run-1";
const ATTEMPT: &str = "att-1";
const NEW: &str = "registry.example.com/payments-api:9f3c2e1";
const OLD: &str = "registry.example.com/payments-api:7ab01d4";
const SIDECAR: &str = "fluent/fluent-bit:3.1.9";
const REV: &str = "c7d2f18e4b9a20d6f1c3e5a7b9d0f2e4a6c8b1d3";

struct World {
    fake: FakeArgo,
    fb: FakeBroker,
    broker: Broker,
    base: String,
    snapshots: Snapshots,
    router: axum::Router,
}

impl World {
    async fn new() -> Self {
        Self::with_argocd_ui_url(Some("https://argocd.example.com".into())).await
    }

    async fn with_argocd_ui_url(argocd_ui_url: Option<String>) -> Self {
        let fake = FakeArgo::new(Some(ARGO_TOKEN.into()));
        let (base, fb) = FakeBroker::start(&fake).await;
        let broker = Broker::new(
            &base,
            token_file("broker", "broker-token-1"),
            Duration::from_secs(5),
        )
        .unwrap();
        let snapshots = Snapshots::new(None);
        // Every request reads Argo CD: the tests change it between them.
        let state = UiState::new(broker.clone(), snapshots.clone(), argocd_ui_url)
            .with_view_cache(Duration::ZERO);
        Self {
            fake,
            fb,
            broker,
            base,
            snapshots,
            router: ui::router(state),
        }
    }

    async fn get(&self, path: &str, context: Option<&str>) -> (StatusCode, Value) {
        let mut req = Request::builder().uri(path);
        if let Some(c) = context {
            req = req.header("x-scarab-frame-context", c);
        }
        let resp = self
            .router
            .clone()
            .oneshot(req.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), 1 << 22)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    /// `/ui/api/status` for the wait on `payments-api`, at gate `state`.
    async fn status(&self, state: &str) -> (StatusCode, Value) {
        self.get("/ui/api/status", Some(&context(state, true)))
            .await
    }

    fn proxied(&self) -> usize {
        self.fb.lock().proxied.len()
    }

    /// A gate API client that keeps its views where this world's panel
    /// reads them.
    fn gate_api(&self) -> GateApi {
        GateApi::new(
            &self.base,
            token_file("api", "api-token-1"),
            Duration::from_secs(5),
        )
        .unwrap()
        .with_snapshots(self.snapshots.clone())
    }
}

/// The header core sends: base64url (no padding) of the context JSON.
fn context(state: &str, inputs: bool) -> String {
    context_for("live", inputs.then_some("payments-api"), state)
}

/// The context of the wait on `app` at gate step `step` (attempt
/// [`ATTEMPT`]); no inputs without an app.
fn context_for(step: &str, app: Option<&str>, state: &str) -> String {
    let mut gate = json!({ "state": state, "resolved_at": if state == "open" { Value::Null } else { json!(1_700_000_000_000i64) } });
    if let Some(app) = app {
        gate["inputs"] = json!({ "app": app, "image": NEW });
    }
    let ctx = json!({
        "v": 1, "org": "acme", "project": "payments", "run": RUN, "point": "step_panel",
        "step": step, "attempt": ATTEMPT, "gate": gate,
    });
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(ctx.to_string())
}

fn pods(new_ready: usize, new_starting: usize, new_failing: usize, old: usize) -> Vec<FakePod> {
    let on = |image: &str, health: &str, message: Option<&str>| FakePod {
        images: vec![image.into(), SIDECAR.into()],
        health: health.into(),
        message: message.map(str::to_string),
    };
    let mut out = Vec::new();
    out.extend((0..new_ready).map(|_| on(NEW, "Healthy", None)));
    out.extend((0..new_starting).map(|_| on(NEW, "Progressing", None)));
    out.extend((0..new_failing).map(|_| {
        on(
            NEW,
            "Degraded",
            Some("Back-off pulling image \"registry.example.com/payments-api:9f3c2e1\""),
        )
    }));
    out.extend((0..old).map(|_| on(OLD, "Healthy", None)));
    out
}

/// `payments-api` with 5 replicas, its target manifests at `target`, its
/// live Deployment at `live`.
fn app(target: &str, live: &str) -> FakeAppSpec {
    FakeAppSpec {
        revision: REV.into(),
        images: vec![target.into(), SIDECAR.into()],
        live_images: Some(vec![live.into(), SIDECAR.into()]),
        replicas: 5,
        sync: "Synced".into(),
        health: "Healthy".into(),
        ..Default::default()
    }
}

fn each_state() -> Vec<(&'static str, FakeAppSpec)> {
    vec![
        (
            "waiting",
            FakeAppSpec {
                pods: Some(pods(0, 0, 0, 5)),
                ..app(OLD, OLD)
            },
        ),
        (
            "syncing",
            FakeAppSpec {
                sync: "OutOfSync".into(),
                pods: Some(pods(0, 0, 0, 5)),
                operation: Some(FakeOperation {
                    phase: "Running".into(),
                    hook_results: vec![FakeHookResult {
                        name: "db-migrate".into(),
                        hook_type: "PreSync".into(),
                        phase: "Running".into(),
                        message: None,
                    }],
                    ..Default::default()
                }),
                ..app(NEW, OLD)
            },
        ),
        (
            "progressing",
            FakeAppSpec {
                health: "Progressing".into(),
                pods: Some(pods(3, 1, 0, 2)),
                operation: Some(FakeOperation {
                    phase: "Running".into(),
                    ..Default::default()
                }),
                ..app(NEW, NEW)
            },
        ),
        (
            "live",
            FakeAppSpec {
                pods: Some(pods(5, 0, 0, 0)),
                operation: Some(FakeOperation {
                    phase: "Succeeded".into(),
                    ..Default::default()
                }),
                ..app(NEW, NEW)
            },
        ),
        (
            "sync_failed",
            FakeAppSpec {
                sync: "OutOfSync".into(),
                pods: Some(pods(0, 0, 0, 5)),
                operation: Some(FakeOperation {
                    phase: "Failed".into(),
                    message: Some(
                        "one or more synchronization tasks completed unsuccessfully".into(),
                    ),
                    hook_results: vec![FakeHookResult {
                        name: "db-migrate".into(),
                        hook_type: "PreSync".into(),
                        phase: "Failed".into(),
                        message: Some("Job has reached the specified backoff limit".into()),
                    }],
                    ..Default::default()
                }),
                ..app(NEW, OLD)
            },
        ),
        (
            "degraded",
            FakeAppSpec {
                health: "Degraded".into(),
                health_message: Some(
                    "Deployment \"payments-api\" exceeded its progress deadline".into(),
                ),
                pods: Some(pods(0, 0, 2, 5)),
                ..app(NEW, NEW)
            },
        ),
    ]
}

#[tokio::test]
async fn an_open_gate_answers_where_the_image_is_in_each_state() {
    let w = World::new().await;
    for (phase, spec) in each_state() {
        w.fake.put_app("argocd", "payments-api", spec);
        let (status, body) = w.status("open").await;
        assert_eq!(status, StatusCode::OK, "{phase}: {body}");
        let v = &body["view"];
        assert_eq!(v["phase"], phase, "{body}");
        assert_eq!(body["error"], Value::Null, "{phase}");
        assert_eq!(body["kept"], Value::Null, "{phase}");
        assert_eq!(
            body["argocd_url"],
            "https://argocd.example.com/applications/argocd/payments-api"
        );
        let stops: Vec<&str> = v["stops"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s.as_str().unwrap())
            .collect();
        let counts = |k: &str| v["pods"][k].as_u64().unwrap();
        match phase {
            "waiting" => {
                assert_eq!(stops, ["current", "todo", "todo", "todo"]);
                assert_eq!(v["rendered_instead"], json!([OLD]));
                assert_eq!((counts("ready"), counts("other")), (0, 5));
            }
            "syncing" => {
                assert_eq!(stops, ["done", "current", "todo", "todo"]);
                assert_eq!(v["operation"]["running_hook"]["name"], "db-migrate");
                assert_eq!(v["changes"][0]["live"], OLD);
                assert_eq!(v["changes"][0]["target"], NEW);
                assert_eq!(
                    v["changes"].as_array().unwrap().len(),
                    1,
                    "the sidecar is unchanged"
                );
            }
            "progressing" => {
                assert_eq!(stops, ["done", "done", "current", "todo"]);
                assert_eq!(
                    (
                        counts("desired"),
                        counts("ready"),
                        counts("starting"),
                        counts("other")
                    ),
                    (5, 3, 1, 2)
                );
                assert_eq!(v["pods"]["other_images"], json!([OLD]));
                let api = &v["containers"][0];
                assert_eq!(
                    (api["name"].as_str(), api["requested"].as_bool()),
                    (Some("app-0"), Some(true))
                );
                assert_eq!(api["live"][0]["image"], NEW, "the target image first");
                let sidecar = &v["containers"][1]["live"][0];
                assert_eq!(
                    (
                        sidecar["image"].as_str(),
                        sidecar["ready"].as_u64(),
                        sidecar["starting"].as_u64()
                    ),
                    (Some(SIDECAR), Some(5), Some(1)),
                    "the sidecar on every Pod, by readiness"
                );
            }
            "live" => {
                assert_eq!(stops, ["done", "done", "done", "done"]);
                assert_eq!((counts("ready"), counts("desired")), (5, 5));
            }
            "sync_failed" => {
                assert_eq!(stops, ["done", "failed", "todo", "todo"]);
                let lines = v["failure"]["lines"].to_string();
                assert!(
                    lines.contains("Job db-migrate (PreSync): Job has reached"),
                    "{lines}"
                );
            }
            "degraded" => {
                assert_eq!(stops, ["done", "done", "failed", "todo"]);
                assert_eq!((counts("failing"), counts("other")), (2, 5));
                let lines = v["failure"]["lines"].to_string();
                assert!(lines.contains("Back-off pulling image"), "{lines}");
            }
            _ => unreachable!(),
        }
    }
}

#[tokio::test]
async fn a_resolved_gate_answers_the_view_kept_when_the_plugin_answered_it() {
    let w = World::new().await;
    let (live_phase, live) = each_state().remove(3);
    assert_eq!(live_phase, "live");
    w.fake.put_app("argocd", "payments-api", live);
    w.fb.lock().pending = vec![pending_gate(
        RUN,
        "live",
        "live",
        ATTEMPT,
        json!({ "app": "payments-api", "image": NEW }),
    )];
    let report = standby::gates_once(&w.broker, &w.gate_api()).await.unwrap();
    assert_eq!(report.released, [format!("{RUN}/live")], "{report:?}");

    // Argo CD moves on after the gate passed.
    let (_, degraded) = each_state().remove(5);
    w.fake.put_app("argocd", "payments-api", degraded);
    let before = w.proxied();
    // `cancelled`, and a state core may add later, read as over too.
    for state in ["passed", "cancelled", "a_later_state"] {
        let (status, body) = w.status(state).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            body["view"]["phase"], "live",
            "{state}: the kept view, not Argo now"
        );
        assert_eq!(body["kept"]["kind"], "at_resolution");
        assert!(body["kept"]["taken_at"].as_i64().unwrap() > 0);
        assert_eq!(body["gate"]["state"], state);
    }
    assert_eq!(
        w.proxied(),
        before,
        "a kept view reads nothing from Argo CD"
    );

    // While core still says `open`, the panel reads Argo CD: a view kept at
    // resolution is shown only once the gate is over.
    let (status, body) = w.status("open").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["view"]["phase"], "degraded", "{body}");
    assert_eq!(body["kept"], Value::Null);
    assert!(w.proxied() > before);
}

#[tokio::test]
async fn two_wait_live_steps_of_one_run_keep_a_view_each() {
    // Attempt ids count per step: both steps wait in the same attempt.
    let w = World::new().await;
    let (_, live) = each_state().remove(3);
    let (_, degraded) = each_state().remove(5);
    w.fake.put_app("argocd", "payments-api", live);
    w.fake.put_app("argocd", "billing-api", degraded);
    w.fb.lock().pending = vec![
        pending_gate(
            RUN,
            "api-live",
            "api-live",
            ATTEMPT,
            json!({ "app": "payments-api", "image": NEW }),
        ),
        pending_gate(
            RUN,
            "billing-live",
            "billing-live",
            ATTEMPT,
            json!({ "app": "billing-api", "image": NEW }),
        ),
    ];
    let report = standby::gates_once(&w.broker, &w.gate_api()).await.unwrap();
    assert_eq!(report.released, [format!("{RUN}/api-live")], "{report:?}");
    assert_eq!(report.failed, [format!("{RUN}/billing-live")], "{report:?}");

    // Both Applications move on; each panel shows its own wait's view.
    let (_, waiting) = each_state().remove(0);
    w.fake.put_app("argocd", "payments-api", waiting.clone());
    w.fake.put_app("argocd", "billing-api", waiting);
    let before = w.proxied();
    for (step, app, state, phase) in [
        ("api-live", "payments-api", "passed", "live"),
        ("billing-live", "billing-api", "failed", "degraded"),
    ] {
        let (status, body) = w
            .get("/ui/api/status", Some(&context_for(step, Some(app), state)))
            .await;
        assert_eq!(status, StatusCode::OK, "{step}");
        assert_eq!(body["kept"]["kind"], "at_resolution", "{step}: {body}");
        assert_eq!(body["view"]["app_name"], app, "{step}: {body}");
        assert_eq!(body["view"]["phase"], phase, "{step}: {body}");
    }
    assert_eq!(w.proxied(), before, "kept views read nothing");
}

#[tokio::test]
async fn a_wait_that_expires_unread_keeps_the_gate_pass_view() {
    let w = World::new().await;
    let (_, progressing) = each_state().remove(2);
    w.fake.put_app("argocd", "payments-api", progressing);
    w.fb.lock().pending = vec![pending_gate(
        RUN,
        "live",
        "live",
        ATTEMPT,
        json!({ "app": "payments-api", "image": NEW }),
    )];
    let api = w.gate_api();
    let report = standby::gates_once(&w.broker, &api).await.unwrap();
    assert_eq!(report.waiting, [format!("{RUN}/live")], "{report:?}");

    // The gate expires; no panel read it while it was open.
    w.fb.lock().pending.clear();
    standby::gates_once(&w.broker, &api).await.unwrap();
    let (_, live) = each_state().remove(3);
    w.fake.put_app("argocd", "payments-api", live);
    let before = w.proxied();
    let (status, body) = w.status("expired").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["kept"]["kind"], "last_seen", "{body}");
    assert_eq!(body["view"]["phase"], "progressing", "{body}");
    assert_eq!(
        body["view"]["pods_known"], false,
        "the gate pass reads no resource tree"
    );
    assert_eq!(w.proxied(), before);
}

#[tokio::test]
async fn a_refused_answer_keeps_the_last_read_that_left_the_wait_open() {
    let w = World::new().await;
    let (_, waiting) = each_state().remove(0);
    w.fake.put_app("argocd", "payments-api", waiting);
    w.fb.lock().pending = vec![pending_gate(
        RUN,
        "live",
        "live",
        ATTEMPT,
        json!({ "app": "payments-api", "image": NEW }),
    )];
    let api = w.gate_api();
    let report = standby::gates_once(&w.broker, &api).await.unwrap();
    assert_eq!(report.waiting, [format!("{RUN}/live")], "{report:?}");

    // Argo CD reports it live, but the gate API refuses the answer: the
    // wait expired meanwhile.
    let (_, live) = each_state().remove(3);
    w.fake.put_app("argocd", "payments-api", live);
    w.fb.lock().release_status.insert("live".into(), 409);
    let report = standby::gates_once(&w.broker, &api).await.unwrap();
    assert_eq!(report.errors.len(), 1, "{report:?}");
    assert!(report.released.is_empty(), "{report:?}");

    // The wait is no longer listed: the plugin keeps the view of its last
    // read that left it waiting, as for any wait it did not answer.
    w.fb.lock().pending.clear();
    standby::gates_once(&w.broker, &api).await.unwrap();
    let (status, body) = w.status("expired").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["kept"]["kind"], "last_seen", "{body}");
    assert_eq!(body["view"]["phase"], "waiting", "{body}");
}

#[tokio::test]
async fn no_argocd_ui_url_means_no_link() {
    let w = World::with_argocd_ui_url(None).await;
    let (_, live) = each_state().remove(3);
    w.fake.put_app("argocd", "payments-api", live);
    let (status, body) = w.status("open").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["view"]["phase"], "live");
    assert_eq!(body["argocd_url"], Value::Null, "{body}");
}

#[tokio::test]
async fn a_gate_resolved_elsewhere_answers_the_last_view_read_while_open_or_none() {
    let w = World::new().await;
    let (_, progressing) = each_state().remove(2);
    w.fake.put_app("argocd", "payments-api", progressing);

    let (_, body) = w.status("expired").await;
    assert_eq!(
        body["view"],
        Value::Null,
        "never read while open: nothing kept"
    );
    assert_eq!(body["error"]["kind"], "no_snapshot");

    let (_, open) = w.status("open").await;
    assert_eq!(open["view"]["phase"], "progressing");
    let (_, live) = each_state().remove(3);
    w.fake.put_app("argocd", "payments-api", live);
    let before = w.proxied();
    let (_, body) = w.status("failed").await;
    assert_eq!(body["view"]["phase"], "progressing");
    assert_eq!(body["kept"]["kind"], "last_seen");
    assert_eq!(w.proxied(), before);
}

#[tokio::test]
async fn argo_cd_out_of_reach_keeps_the_last_view_and_says_so() {
    let w = World::new().await;
    let (_, progressing) = each_state().remove(2);
    w.fake.put_app("argocd", "payments-api", progressing);
    let (_, first) = w.status("open").await;
    assert_eq!(first["view"]["phase"], "progressing");
    w.fb.lock().upstream.insert(
        "/api/v1/applications/payments-api".into(),
        Upstream::Status(503),
    );
    let (status, body) = w.status("open").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["error"]["kind"], "argocd_unreachable");
    assert_eq!(body["error"]["status"], 503);
    assert_eq!(
        body["view"]["phase"], "progressing",
        "the last view, marked by the error"
    );
}

#[tokio::test]
async fn a_missing_or_bad_context_is_400_and_a_wait_without_inputs_is_404() {
    let w = World::new().await;
    assert_eq!(
        w.get("/ui/api/status", None).await.0,
        StatusCode::BAD_REQUEST
    );
    for bad in [
        "not base64!".to_string(),
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("{\"v\":2}"),
    ] {
        let (status, body) = w.get("/ui/api/status", Some(&bad)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}");
        assert_eq!(body["error"], "bad_context");
    }
    let (status, body) = w
        .get("/ui/api/status", Some(&context("not_reached", false)))
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], "no_inputs");
    assert_eq!(w.proxied(), 0, "nothing is read without a wait");
}

#[tokio::test]
async fn the_page_is_static_files_and_fonts_with_no_inline_script_or_outside_url() {
    let w = World::new().await;
    for (path, kind) in [
        ("/ui/step.html", "text/html"),
        ("/ui/app.js", "text/javascript"),
        ("/ui/style.css", "text/css"),
    ] {
        let resp = w
            .router
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        let headers = resp.headers().clone();
        assert!(
            headers["content-type"].to_str().unwrap().starts_with(kind),
            "{path}"
        );
        let etag = headers["etag"].to_str().unwrap().to_string();
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        assert!(!text.contains("://"), "{path} names no outside URL");
        if kind == "text/html" {
            assert!(!text.contains("<script>"), "no inline script");
            assert!(!text.contains("style="), "no inline style");
        }
        let again = w
            .router
            .clone()
            .oneshot(
                Request::builder()
                    .uri(path)
                    .header("if-none-match", &etag)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(again.status(), StatusCode::NOT_MODIFIED, "{path}");
    }
    assert_eq!(
        w.get("/ui/../manifest.json", None).await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn the_page_serves_its_own_fonts_as_woff2() {
    let w = World::new().await;
    for (path, len) in [
        ("/ui/fonts/inter-latin-400-normal.woff2", 23_664),
        ("/ui/fonts/inter-latin-600-normal.woff2", 24_452),
        ("/ui/fonts/jetbrains-mono-latin-500-normal.woff2", 21_832),
    ] {
        let resp = w
            .router
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "{path}");
        assert_eq!(resp.headers()["content-type"], "font/woff2", "{path}");
        assert_eq!(resp.headers()["cache-control"], "no-cache", "{path}");
        assert!(resp.headers().contains_key("etag"), "{path}");
        let body = axum::body::to_bytes(resp.into_body(), 1 << 20)
            .await
            .unwrap();
        assert_eq!(body.len(), len, "{path}");
        assert_eq!(&body[..4], b"wOF2", "{path}");
    }
}
