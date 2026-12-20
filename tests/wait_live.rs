//! `wait-live` as the plugin answers it: one gate pass
//! ([`scarab_plugin_argocd::standby::gates_once`]) asks the broker who it is,
//! lists the open waits of that org, reads the Application through the read
//! proxy, and releases the wait with the synced revision once Argo CD
//! reports it live at the image, or fails it with Argo's reason once Argo
//! gives up. While Argo has not decided, it posts why as the wait's note.
//!
//! The broker is the fake in `tests/support/fake_broker.rs`; these cases
//! assert the bodies the plugin sends it. What core does with them (the
//! Run's Step passes or fails, the outputs reach the next Step) is core's to
//! test. An `app` that is not an Application name is in `gate_pass.rs`.

mod support;

use std::time::Duration;

use serde_json::{json, Value};

use scarab_plugin_argocd::broker::Broker;
use scarab_plugin_argocd::connections::Connections;
use scarab_plugin_argocd::gates::GateApi;
use scarab_plugin_argocd::standby;
use support::fake_argocd::{FakeAppSpec, FakeArgo, FakeOperation};
use support::fake_broker::{pending_gate, token_file, FakeBroker, ARGO_TOKEN};

const RUN: &str = "run-7";
const ATTEMPT: &str = "attempt-1";
const IMAGE: &str = "ghcr.io/acme/payments-api:1.4.2";
const REVISION: &str = "9f1c2e7b9f1c2e7b9f1c2e7b9f1c2e7b9f1c2e7b";

fn spec(sync: &str, health: &str, operation: Option<FakeOperation>) -> FakeAppSpec {
    FakeAppSpec {
        revision: REVISION.into(),
        images: vec![IMAGE.into()],
        sync: sync.into(),
        health: health.into(),
        operation,
        ..Default::default()
    }
}

struct World {
    fake: FakeArgo,
    fb: FakeBroker,
    connections: Connections,
    api: GateApi,
}

/// One open wait on `payments-api` at [`IMAGE`]: step `step`, step key `key`.
async fn world(step: &str, key: &str) -> World {
    let fake = FakeArgo::new(Some(ARGO_TOKEN.into()));
    let (base, fb) = FakeBroker::start(&fake).await;
    fb.lock().pending = vec![pending_gate(
        RUN,
        step,
        key,
        ATTEMPT,
        json!({ "app": "payments-api", "image": IMAGE }),
    )];
    let timeout = Duration::from_secs(5);
    World {
        connections: Connections::new(
            Broker::new(&base, token_file("broker", "broker-token-1"), timeout).unwrap(),
        ),
        api: GateApi::new(&base, token_file("api", "api-token-1"), timeout).unwrap(),
        fake,
        fb,
    }
}

impl World {
    fn notes(&self) -> Vec<(String, Value)> {
        self.fb.lock().notes.clone()
    }

    fn answers(&self) -> Vec<(String, Value)> {
        self.fb.lock().answers.clone()
    }

    /// Every Argo request came through the broker with the bound credential.
    fn finish(self) {
        for r in self.fake.requests() {
            assert!(r.authorized, "{r:?} reached Argo without the credential");
        }
    }
}

#[tokio::test]
async fn wait_live_releases_the_wait_with_the_synced_revision_once_argo_reports_the_image_live() {
    let w = world("live", "live").await;
    let key = format!("{RUN}/live");

    // Argo has not synced it yet: the wait stays open, and why is its note.
    w.fake
        .put_app("argocd", "payments-api", spec("OutOfSync", "Healthy", None));
    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert_eq!(report.waiting, std::slice::from_ref(&key), "{report:?}");
    assert!(w.answers().is_empty());
    let notes = w.notes();
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert_eq!(notes[0].0, "live");
    assert_eq!(
        notes[0].1,
        json!({ "attempt": ATTEMPT, "note": report.waiting_why[&key] })
    );

    // Synced and healthy, but at another image: still waiting, and the new
    // reason replaces the note.
    let mut other = spec("Synced", "Healthy", None);
    other.images = vec!["ghcr.io/acme/payments-api:1.4.1".into()];
    w.fake.put_app("argocd", "payments-api", other);
    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert_eq!(report.waiting, std::slice::from_ref(&key), "{report:?}");
    assert!(w.answers().is_empty());
    let notes = w.notes();
    assert_eq!(notes.len(), 2, "{notes:?}");
    let second = notes[1].1["note"].as_str().unwrap();
    assert!(
        second.contains("ghcr.io/acme/payments-api:1.4.1"),
        "{second}"
    );
    assert_ne!(notes[0].1["note"], notes[1].1["note"]);

    // Live at the image: released with the synced revision.
    w.fake
        .put_app("argocd", "payments-api", spec("Synced", "Healthy", None));
    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert_eq!(report.released, [key], "{report:?}");
    assert_eq!(
        w.answers(),
        [(
            "live".to_string(),
            json!({ "attempt": ATTEMPT, "passed": true, "outputs": { "revision": REVISION } })
        )]
    );
    assert_eq!(w.notes().len(), 2, "no note on a released wait");

    // Nothing left to answer.
    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert_eq!(report, Default::default());
    assert_eq!(w.answers().len(), 1);

    // Each pass listed the org whoami named.
    let lists: Vec<String> =
        w.fb.lock()
            .api
            .iter()
            .filter(|s| s.method == "GET")
            .map(|s| s.path_and_query())
            .collect();
    assert_eq!(
        lists,
        ["/v1/orgs/acme/gates?pending=true&releaser=me&limit=100"; 4]
    );
    w.finish();
}

#[tokio::test]
async fn wait_live_fails_the_wait_with_argos_reason_when_argo_gives_up() {
    // A Step from a library: its key, not its id, names it in the URL.
    let w = world("deploy/live", "deploy-live").await;
    w.fake.put_app(
        "argocd",
        "payments-api",
        spec(
            "OutOfSync",
            "Degraded",
            Some(FakeOperation {
                phase: "Failed".into(),
                message: Some("one or more synchronization tasks completed unsuccessfully".into()),
                ..Default::default()
            }),
        ),
    );
    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert_eq!(report.failed, [format!("{RUN}/deploy/live")], "{report:?}");
    let answers = w.answers();
    assert_eq!(answers.len(), 1, "{answers:?}");
    let (step, body) = &answers[0];
    assert_eq!(step, "deploy-live");
    assert_eq!(body["attempt"], ATTEMPT);
    assert_eq!(body["passed"], false);
    assert!(body.get("outputs").is_none(), "{body}");
    let reason = body["reason"].as_str().unwrap();
    assert!(reason.starts_with("sync failed"), "{reason}");
    assert!(
        reason.contains("one or more synchronization tasks completed unsuccessfully"),
        "{reason}"
    );
    assert!(w.fb.pending_steps().is_empty());
    assert!(w.notes().is_empty());
    w.finish();
}

#[tokio::test]
async fn an_earlier_revisions_failed_sync_does_not_fail_a_wait_before_argo_renders_its_image() {
    let w = world("live", "live").await;
    let key = format!("{RUN}/live");

    // The sync of the revision Argo CD targets failed, and that revision
    // renders 1.4.1: Argo CD has not picked up the commit that names 1.4.2.
    // The wait goes on, and its note says what Argo CD reports.
    let mut earlier = spec(
        "OutOfSync",
        "Healthy",
        Some(FakeOperation {
            phase: "Failed".into(),
            message: Some("one or more objects failed to apply".into()),
            ..Default::default()
        }),
    );
    earlier.images = vec!["ghcr.io/acme/payments-api:1.4.1".into()];
    w.fake.put_app("argocd", "payments-api", earlier);
    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert_eq!(report.waiting, std::slice::from_ref(&key), "{report:?}");
    assert!(report.failed.is_empty(), "{report:?}");
    assert!(w.answers().is_empty());
    let why = &report.waiting_why[&key];
    assert!(why.contains("ghcr.io/acme/payments-api:1.4.1"), "{why}");
    assert!(why.contains("Argo CD reports sync failed"), "{why}");
    let notes = w.notes();
    assert_eq!(notes.len(), 1, "{notes:?}");
    assert_eq!(notes[0].1["note"], json!(why));

    // Argo CD picks up the new commit and syncs it: released.
    let new_revision = "0b7833a10b7833a10b7833a10b7833a10b7833a1";
    let mut synced = spec(
        "Synced",
        "Healthy",
        Some(FakeOperation {
            phase: "Succeeded".into(),
            ..Default::default()
        }),
    );
    synced.revision = new_revision.into();
    w.fake.put_app("argocd", "payments-api", synced);
    let report = standby::gates_once(&w.connections, &w.api).await.unwrap();
    assert_eq!(report.released, [key], "{report:?}");
    assert_eq!(
        w.answers(),
        [(
            "live".to_string(),
            json!({ "attempt": ATTEMPT, "passed": true, "outputs": { "revision": new_revision } })
        )]
    );
    w.finish();
}
