//! Several Argo CDs in one installation (ADR 0097): the `argocd` slot holds
//! named connections, each in front of its own fake Argo CD
//! (`tests/support/fake_broker.rs`). Each wait reads the Argo CD its Run
//! chose and no other, the step panel's read cache keeps connections apart,
//! and a suspended connection's waits are left open and unread until it is
//! resumed.

mod support;

use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine;
use serde_json::{json, Value};
use tower::ServiceExt;

use scarab_plugin_argocd::broker::Broker;
use scarab_plugin_argocd::connections::Connections;
use scarab_plugin_argocd::gates::GateApi;
use scarab_plugin_argocd::snapshot::Snapshots;
use scarab_plugin_argocd::standby;
use scarab_plugin_argocd::ui::{self, UiState};
use support::fake_argocd::{FakeAppSpec, FakeArgo};
use support::fake_broker::{pending_gate, pending_gate_on, token_file, FakeBroker, ARGO_TOKEN};

const RUN: &str = "run-1";
const IMAGE: &str = "ghcr.io/acme/web:1.4.2";
const APP: &str = "web";

fn live() -> FakeAppSpec {
    FakeAppSpec {
        revision: "abc123".into(),
        images: vec![IMAGE.into()],
        sync: "Synced".into(),
        health: "Healthy".into(),
        ..Default::default()
    }
}

fn out_of_sync() -> FakeAppSpec {
    FakeAppSpec {
        sync: "OutOfSync".into(),
        ..live()
    }
}

struct World {
    fb: FakeBroker,
    connections: Connections,
    api: GateApi,
}

/// The fake broker with each `(name, argo)` bound in the `argocd` slot.
async fn world(bound: &[(&str, &FakeArgo)]) -> World {
    let (base, fb) = FakeBroker::start_with(bound).await;
    let timeout = Duration::from_secs(5);
    World {
        connections: Connections::new(
            Broker::new(&base, token_file("broker", "broker-token-1"), timeout).unwrap(),
        ),
        api: GateApi::new(&base, token_file("api", "api-token-1"), timeout).unwrap(),
        fb,
    }
}

impl World {
    /// The step panel, its read cache on (one read answers every viewer for
    /// a minute), as production keeps it for [`ui::VIEW_CACHE`].
    fn panel(&self) -> axum::Router {
        let state = UiState::new(self.connections.clone(), Snapshots::new(None))
            .with_view_cache(Duration::from_secs(60));
        ui::router(state)
    }

    fn answered(&self) -> Vec<(String, bool)> {
        self.fb
            .lock()
            .answers
            .iter()
            .map(|(step, body)| (step.clone(), body["passed"].as_bool().unwrap()))
            .collect()
    }
}

fn argo() -> FakeArgo {
    FakeArgo::new(Some(ARGO_TOKEN.into()))
}

/// How many requests reached `argo` for [`APP`].
fn reads_of_app(argo: &FakeArgo) -> usize {
    argo.requests()
        .iter()
        .filter(|r| {
            r.path_and_query
                .starts_with(&format!("/api/v1/applications/{APP}"))
        })
        .count()
}

/// The frame context of an open wait at gate step `step` that chose
/// `connections` (none when `None`).
fn context(step: &str, connections: Option<Value>) -> String {
    let mut gate = json!({
        "state": "open", "resolved_at": null,
        "inputs": { "app": APP, "image": IMAGE },
    });
    if let Some(c) = connections {
        gate["connections"] = c;
    }
    let ctx = json!({
        "v": 1, "org": "acme", "project": "web", "run": RUN, "point": "step_panel",
        "step": step, "attempt": "a1", "gate": gate,
    });
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(ctx.to_string())
}

async fn status(panel: &axum::Router, context: &str) -> Value {
    let req = Request::builder()
        .uri("/ui/api/status")
        .header("x-scarab-frame-context", context)
        .body(Body::empty())
        .unwrap();
    let resp = panel.clone().oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 22)
        .await
        .unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn two_waits_for_one_app_and_image_each_read_their_own_argo_cd() {
    // The same Application name and image in two Argo CDs: live in
    // staging, not synced yet in qa.
    let (staging, qa) = (argo(), argo());
    staging.put_app("argocd", APP, live());
    qa.put_app("argocd", APP, out_of_sync());
    let w = world(&[("staging", &staging), ("qa", &qa)]).await;
    let inputs = json!({ "app": APP, "image": IMAGE });
    w.fb.lock().pending = vec![
        pending_gate_on(
            RUN,
            "live-staging",
            "live-staging",
            "a1",
            inputs.clone(),
            "staging",
        ),
        pending_gate_on(RUN, "live-qa", "live-qa", "a1", inputs, "qa"),
    ];

    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert_eq!(
        report.released,
        [format!("{RUN}/live-staging")],
        "{report:?}"
    );
    assert_eq!(report.waiting, [format!("{RUN}/live-qa")], "{report:?}");
    assert_eq!(w.answered(), [("live-staging".to_string(), true)]);
    assert!(reads_of_app(&staging) > 0 && reads_of_app(&qa) > 0);
    let through: std::collections::BTreeSet<String> =
        w.fb.proxied_connections().into_iter().collect();
    assert_eq!(
        through.iter().collect::<Vec<_>>(),
        ["qa", "staging"],
        "no read went to another connection"
    );

    // The panel, with its cache on: a qa gate right after a staging one for
    // the same app and image gets qa's read, not staging's cached one.
    let panel = w.panel();
    let s = status(
        &panel,
        &context("live-staging", Some(json!({ "argocd": "staging" }))),
    )
    .await;
    assert_eq!(s["view"]["phase"], "live", "{s}");
    let qa_reads = reads_of_app(&qa);
    let q = status(&panel, &context("live-qa", Some(json!({ "argocd": "qa" })))).await;
    assert_ne!(q["view"]["phase"], "live", "{q}");
    assert!(reads_of_app(&qa) > qa_reads, "qa's gate read qa's Argo CD");
    // The cache still answers a second viewer of each.
    let (staging_reads, qa_reads) = (reads_of_app(&staging), reads_of_app(&qa));
    status(
        &panel,
        &context("live-staging", Some(json!({ "argocd": "staging" }))),
    )
    .await;
    status(&panel, &context("live-qa", Some(json!({ "argocd": "qa" })))).await;
    assert_eq!(
        (reads_of_app(&staging), reads_of_app(&qa)),
        (staging_reads, qa_reads)
    );
}

#[tokio::test]
async fn a_wait_that_names_no_connection_reads_default() {
    let (default, qa) = (argo(), argo());
    default.put_app("argocd", APP, live());
    qa.put_app("argocd", APP, live());
    let w = world(&[("default", &default), ("qa", &qa)]).await;
    let inputs = json!({ "app": APP, "image": IMAGE });
    w.fb.lock().pending = vec![
        // A server before named connections lists no `connections`.
        pending_gate(RUN, "old", "old", "a1", inputs.clone()),
        // A step that named none: core fills in `default`.
        pending_gate_on(RUN, "unnamed", "unnamed", "a1", inputs, "default"),
    ];

    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert_eq!(report.released.len(), 2, "{report:?}");
    assert!(reads_of_app(&default) > 0);
    assert_eq!(reads_of_app(&qa), 0, "nothing was read from qa");

    // The panel of a gate whose context names none reads `default` too.
    let panel = w.panel();
    let before = reads_of_app(&default);
    let s = status(&panel, &context("unnamed", None)).await;
    assert_eq!(s["view"]["phase"], "live", "{s}");
    assert!(reads_of_app(&default) > before);
    assert_eq!(reads_of_app(&qa), 0);
}

#[tokio::test]
async fn a_suspended_connection_is_not_read_until_it_is_resumed() {
    let (staging, qa) = (argo(), argo());
    staging.put_app("argocd", APP, live());
    qa.put_app("argocd", APP, live());
    let w = world(&[("staging", &staging), ("qa", &qa)]).await;
    w.fb.suspend("qa", true);
    let inputs = json!({ "app": APP, "image": IMAGE });
    w.fb.lock().pending = vec![
        pending_gate_on(RUN, "live-qa", "live-qa", "a1", inputs.clone(), "qa"),
        pending_gate_on(RUN, "live-staging", "live-staging", "a1", inputs, "staging"),
    ];

    let key = format!("{RUN}/live-qa");
    for _ in 0..3 {
        let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
        assert!(
            report.held[&key].contains("`qa` is suspended"),
            "{report:?}"
        );
        assert!(report.errors.is_empty(), "{report:?}");
    }
    assert_eq!(reads_of_app(&qa), 0, "a suspended connection is not read");
    assert_eq!(w.answered(), [("live-staging".to_string(), true)]);
    let notes = w.fb.lock().notes.clone();
    assert_eq!(notes.len(), 1, "one note, not one a pass: {notes:?}");
    assert_eq!(notes[0].0, "live-qa");

    // The panel says so, and reads nothing either.
    let panel = w.panel();
    let q = status(&panel, &context("live-qa", Some(json!({ "argocd": "qa" })))).await;
    assert_eq!(
        q["error"],
        json!({ "kind": "connection_suspended", "connection": "qa" }),
        "{q}"
    );
    assert_eq!(reads_of_app(&qa), 0);

    // Resumed: the next pass, whose `whoami` lists it again, reads it.
    w.fb.suspend("qa", false);
    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert_eq!(report.released, [key], "{report:?}");
    assert!(report.held.is_empty(), "{report:?}");
    assert!(reads_of_app(&qa) > 0);
}

#[tokio::test]
async fn a_wait_naming_a_connection_not_bound_is_left_open_and_never_read_elsewhere() {
    let default = argo();
    default.put_app("argocd", APP, live());
    let w = world(&[("default", &default)]).await;
    let inputs = json!({ "app": APP, "image": IMAGE });
    w.fb.lock().pending = vec![pending_gate_on(RUN, "live", "live", "a1", inputs, "prod")];

    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert!(
        report.held[&format!("{RUN}/live")].contains("no Argo CD connection `prod`"),
        "{report:?}"
    );
    assert!(w.answered().is_empty());
    assert!(w.fb.lock().notes.is_empty());
    assert!(
        w.fb.lock().proxied.is_empty(),
        "no read through any connection"
    );

    // Bound later: the next pass reads it.
    let prod = argo();
    prod.put_app("argocd", APP, live());
    w.fb.bind("prod", &prod);
    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert_eq!(report.released, [format!("{RUN}/live")], "{report:?}");
    assert_eq!(reads_of_app(&default), 0);
}
