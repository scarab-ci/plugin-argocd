//! The `wait-live` gate pass ([`resolve_pass`]) against the fake broker
//! (`tests/support/fake_broker.rs`): its read proxy forwards to the
//! in-process fake Argo CD and adds the Argo token, and its gate API lists
//! the open waits and records each answer. A test can make one Argo path
//! hang, answer late, or answer with an error status, so these cases pin
//! what the pass does when Argo or the broker misbehave. `wait_live.rs`
//! covers what the plugin answers as Argo moves; core's own tests cover what
//! core does with the answer.

mod support;

use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};

use scarab_plugin_argocd::broker::Broker;
use scarab_plugin_argocd::connections::Connections;
use scarab_plugin_argocd::gates::{
    resolve_pass, GateApi, PassReport, GATE_READS_AT_ONCE, PASSES_PER_MANAGED_READ,
};
use support::fake_argocd::{FakeAppSpec, FakeArgo};
use support::fake_broker::{pending_gate, token_file, FakeBroker, Upstream, ARGO_TOKEN, ORG};

const RUN: &str = "run-1";
const IMAGE: &str = "ghcr.io/acme/web:1.4.2";
const REVISION: &str = "9f1c2e7b9f1c2e7b9f1c2e7b9f1c2e7b9f1c2e7b";

struct World {
    fake: FakeArgo,
    fb: FakeBroker,
    connections: Connections,
    api: GateApi,
    broker_token: PathBuf,
}

impl World {
    async fn new(request_timeout: Duration) -> Self {
        let fake = FakeArgo::new(Some(ARGO_TOKEN.into()));
        let (base, fb) = FakeBroker::start(&fake).await;
        let broker_token = token_file("broker", "broker-token-1");
        let api_token = token_file("api", "api-token-1");
        let broker = Broker::new(&base, broker_token.clone(), request_timeout).unwrap();
        let connections = Connections::new(broker);
        connections.refresh().await.unwrap();
        Self {
            connections,
            api: GateApi::new(&base, api_token, request_timeout).unwrap(),
            fake,
            fb,
            broker_token,
        }
    }

    /// A live Application at [`IMAGE`] in Argo's default namespace.
    fn live(&self, name: &str) {
        self.fake.put_app("argocd", name, live_spec());
    }

    fn upstream(&self, argo_path: &str, u: Upstream) {
        self.fb.lock().upstream.insert(argo_path.into(), u);
    }

    fn clear_upstream(&self) {
        self.fb.lock().upstream.clear();
    }

    /// One open `wait-live` wait per app, step `live-<app>`.
    fn waits(&self, apps: &[&str]) {
        self.fb.lock().pending = apps
            .iter()
            .map(|a| wait(a, json!({ "app": a, "image": IMAGE })))
            .collect();
    }

    fn answered_steps(&self) -> Vec<String> {
        self.fb.answered_steps()
    }

    fn pending_steps(&self) -> Vec<String> {
        self.fb.pending_steps()
    }

    async fn pass(&self) -> PassReport {
        resolve_pass(&self.connections, &self.api, ORG)
            .await
            .unwrap()
    }
}

fn live_spec() -> FakeAppSpec {
    FakeAppSpec {
        revision: REVISION.into(),
        images: vec![IMAGE.into()],
        sync: "Synced".into(),
        health: "Healthy".into(),
        ..Default::default()
    }
}

fn wait(app: &str, inputs: Value) -> Value {
    let step = format!("live-{}", app.replace('/', "-"));
    pending_gate(RUN, &step, &step, &format!("attempt-{app}"), inputs)
}

fn key(app: &str) -> String {
    format!("{RUN}/live-{app}")
}

#[tokio::test]
async fn a_hung_application_does_not_hold_up_the_other_gates() {
    let timeout = Duration::from_secs(5);
    let w = Arc::new(World::new(timeout).await);
    for app in ["stuck", "a", "b", "c"] {
        w.live(app);
    }
    // `stuck` is first in the list and never answers; `a` answers last of
    // the three that do.
    w.upstream("/api/v1/applications/stuck", Upstream::Hang);
    w.upstream(
        "/api/v1/applications/a",
        Upstream::Delay(Duration::from_millis(300)),
    );
    w.waits(&["stuck", "a", "b", "c"]);

    let started = Instant::now();
    let pass = tokio::spawn({
        let w = w.clone();
        async move { w.pass().await }
    });
    while w.answered_steps().len() < 3 && started.elapsed() < timeout {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let answered_after = started.elapsed();
    assert!(
        answered_after < Duration::from_secs(2),
        "the three readable gates were answered after {answered_after:?}, \
         behind the hung read (request timeout {timeout:?})"
    );
    let mut answered = w.answered_steps();
    answered.sort();
    assert_eq!(answered, ["live-a", "live-b", "live-c"]);

    let report = pass.await.unwrap();
    // The report lists waits in the order the gate API listed them,
    // whatever order the reads finished in.
    assert_eq!(report.released, [key("a"), key("b"), key("c")]);
    assert_eq!(report.errors.len(), 1, "{:?}", report.errors);
    assert!(
        report.errors[0].starts_with(&format!("{}: reading `stuck`", key("stuck"))),
        "{:?}",
        report.errors
    );
    assert_eq!(w.pending_steps(), ["live-stuck"]);
}

#[tokio::test]
async fn a_pass_reads_at_most_its_bound_of_applications_at_once() {
    let w = World::new(Duration::from_secs(5)).await;
    let apps: Vec<String> = (0..3 * GATE_READS_AT_ONCE)
        .map(|i| format!("app-{i}"))
        .collect();
    let names: Vec<&str> = apps.iter().map(String::as_str).collect();
    for app in &names {
        w.live(app);
        w.upstream(
            &format!("/api/v1/applications/{app}"),
            Upstream::Delay(Duration::from_millis(100)),
        );
    }
    w.waits(&names);
    let report = w.pass().await;
    assert_eq!(report.released.len(), names.len(), "{report:?}");
    assert_eq!(
        w.fb.most_in_flight.load(Ordering::SeqCst),
        GATE_READS_AT_ONCE,
        "proxied requests in flight at once"
    );
}

fn proxied_paths(w: &World) -> Vec<String> {
    w.fb.proxied_paths()
}

#[tokio::test]
async fn an_error_status_on_a_read_leaves_the_wait_open_for_the_next_pass() {
    // 409 is not something Argo answers to a GET; 429 and 503 are the
    // broker's own limits (per installation, and broker-wide), each with a
    // Retry-After. The pass treats all three alike: the wait is not
    // answered, the read is not retried within the pass, the other waits
    // go on, and the next pass reads it again. The Retry-After is parsed
    // (`BrokerError::Status::retry_after`) but the pass does not wait on
    // it: the next pass comes a gate interval (15s) later anyway.
    for status in [409u16, 429, 503] {
        let w = World::new(Duration::from_secs(5)).await;
        w.live("web");
        w.live("api");
        w.upstream("/api/v1/applications/web", Upstream::Status(status));
        w.waits(&["web", "api"]);

        let report = w.pass().await;
        assert_eq!(report.released, [key("api")], "{status}: {report:?}");
        assert_eq!(report.errors.len(), 1, "{status}: {report:?}");
        assert!(
            report.errors[0].starts_with(&format!(
                "{}: reading `web`: broker answered {status}",
                key("web")
            )),
            "{status}: {:?}",
            report.errors
        );
        assert_eq!(w.answered_steps(), ["live-api"], "{status}");
        assert_eq!(
            proxied_paths(&w)
                .iter()
                .filter(|p| p.starts_with("/api/v1/applications/web"))
                .count(),
            1,
            "{status}: one read of `web` in the pass, no retry"
        );
        assert_eq!(w.pending_steps(), ["live-web"], "{status}");

        w.clear_upstream();
        let report = w.pass().await;
        assert_eq!(report.released, [key("web")], "{status}: {report:?}");
        assert!(w.pending_steps().is_empty(), "{status}");
    }
}

/// The text of every note posted, in order.
fn notes(w: &World) -> Vec<String> {
    let notes = w.fb.lock().notes.clone();
    notes
        .iter()
        .map(|(_, body)| body["note"].as_str().unwrap().to_string())
        .collect()
}

/// `web` as Argo CD shows it before its auto-sync: the wait goes on.
fn out_of_sync(w: &World) {
    w.fake.put_app(
        "argocd",
        "web",
        FakeAppSpec {
            sync: "OutOfSync".into(),
            ..live_spec()
        },
    );
}

const WEB: &str = "/api/v1/applications/web";
const WEB_MANAGED: &str = "/api/v1/applications/web/managed-resources";

#[tokio::test]
async fn a_403_from_argo_is_noted_once_and_the_usual_reason_comes_back_when_it_can_be_read() {
    let w = World::new(Duration::from_secs(5)).await;
    out_of_sync(&w);
    w.waits(&["web"]);
    let first = w.pass().await;
    let usual = first.waiting_why[&key("web")].clone();
    assert_eq!(notes(&w), std::slice::from_ref(&usual));

    w.upstream(WEB, Upstream::Status(403));
    for _ in 0..3 {
        let report = w.pass().await;
        assert_eq!(report.errors.len(), 1, "{report:?}");
        assert!(report.failed.is_empty(), "{report:?}");
    }
    let posted = notes(&w);
    assert_eq!(posted.len(), 2, "one note, not one a pass: {posted:?}");
    // Argo CD answers 403 for a missing Application too, so the note says
    // both, and nothing of the response but its status.
    assert_eq!(
        posted[1],
        "Argo CD refused (403) to show Application `web` through connection `default`. \
         Its token may not read it, or there is no Application of that name: \
         Argo CD answers both the same way. The gate goes on waiting."
    );
    assert!(w.answered_steps().is_empty(), "the gate is not failed");
    assert_eq!(w.pending_steps(), ["live-web"]);

    // Readable again and unchanged: the reason comes from the reused read,
    // and replaces the note all the same.
    w.clear_upstream();
    assert_eq!(w.pass().await, first);
    assert_eq!(reads_of(&w, "web").1, 1, "the managed resources read once");
    assert_eq!(notes(&w).last(), Some(&usual));
    assert_eq!(notes(&w).len(), 3);

    w.live("web");
    assert_eq!(w.pass().await.released, [key("web")]);
}

#[tokio::test]
async fn a_401_or_404_from_argo_is_noted_on_the_first_pass() {
    for (status, says) in [
        (
            401u16,
            "Argo CD did not accept the token of connection `default` (401).",
        ),
        (
            404,
            "Argo CD answered 404 for Application `web` through connection `default`.",
        ),
    ] {
        // On either read.
        for path in [WEB, WEB_MANAGED] {
            let w = World::new(Duration::from_secs(5)).await;
            w.live("web");
            w.upstream(path, Upstream::Status(status));
            w.waits(&["web"]);
            w.pass().await;
            let posted = notes(&w);
            assert_eq!(posted.len(), 1, "{status} on {path}: {posted:?}");
            assert!(posted[0].starts_with(says), "{status}: {posted:?}");
            assert!(
                !posted[0].contains("upstream"),
                "the note shows the response's body: {posted:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_failure_that_may_pass_is_noted_on_the_third_failed_pass_in_a_row() {
    let w = World::new(Duration::from_secs(5)).await;
    out_of_sync(&w);
    w.waits(&["web"]);
    let usual = w.pass().await.waiting_why[&key("web")].clone();

    // Two failed passes, then a good one: the count starts over.
    w.upstream(WEB, Upstream::Status(503));
    w.pass().await;
    w.pass().await;
    w.clear_upstream();
    w.pass().await;
    w.upstream(WEB, Upstream::Status(503));
    w.pass().await;
    w.pass().await;
    assert_eq!(notes(&w), std::slice::from_ref(&usual));

    w.pass().await;
    w.pass().await;
    assert_eq!(
        notes(&w),
        [
            usual,
            "Argo CD answered 503 through connection `default`. The gate goes on waiting.".into()
        ]
    );
    assert!(w.answered_steps().is_empty());
}

#[tokio::test]
async fn managed_resources_that_fail_every_pass_are_noted_though_the_application_reads() {
    let w = World::new(Duration::from_secs(5)).await;
    w.live("web");
    w.upstream(WEB_MANAGED, Upstream::Status(503));
    w.waits(&["web"]);
    w.pass().await;
    w.pass().await;
    assert!(notes(&w).is_empty(), "{:?}", notes(&w));
    w.pass().await;
    let posted = notes(&w);
    assert_eq!(posted.len(), 1, "{posted:?}");
    assert!(posted[0].starts_with("Argo CD answered 503"), "{posted:?}");
}

#[tokio::test]
async fn the_brokers_own_answer_is_not_noted_as_argo_cds() {
    for (status, says) in [
        (
            403u16,
            "Scarab did not pass on the read through connection `default` (403).",
        ),
        (
            429,
            "Scarab did not pass on the read through connection `default` (429).",
        ),
        (
            502,
            "Argo CD could not be read through connection `default`.",
        ),
    ] {
        let w = World::new(Duration::from_secs(5)).await;
        w.live("web");
        w.upstream(WEB, Upstream::BrokerStatus(status));
        w.waits(&["web"]);
        w.pass().await;
        w.pass().await;
        assert!(notes(&w).is_empty(), "{status}: {:?}", notes(&w));
        w.pass().await;
        assert_eq!(
            notes(&w),
            [format!("{says} The gate goes on waiting.")],
            "{status}"
        );
    }
}

#[tokio::test]
async fn a_409_on_the_answer_is_reported_and_the_pass_goes_on() {
    // The gate API answers 409 to a wait that passed its expiry (or whose
    // attempt moved on): the answer is reported once, not retried within
    // the pass, and the other waits are answered.
    let w = World::new(Duration::from_secs(5)).await;
    w.live("web");
    w.live("api");
    w.waits(&["web", "api"]);
    w.fb.lock().release_status.insert("live-web".into(), 409);

    let report = w.pass().await;
    assert_eq!(report.released, [key("api")], "{report:?}");
    assert_eq!(report.errors.len(), 1, "{report:?}");
    assert!(
        report.errors[0].starts_with(&format!("{}: answering: broker answered 409", key("web"))),
        "{:?}",
        report.errors
    );
    let mut answered = w.answered_steps();
    answered.sort();
    assert_eq!(answered, ["live-api", "live-web"], "one answer each");
}

#[tokio::test]
async fn the_plugin_sends_its_own_rotating_token_and_never_the_argo_token() {
    // Two credentials rotate. The broker token is a projected ServiceAccount
    // token the kubelet rewrites in place: the plugin re-reads the file for
    // every request, so the request after a rotation carries the new one.
    // The Argo token is bound in the broker, which adds it to each proxied
    // request: the plugin never holds it, so a re-bind needs nothing from
    // the plugin. What the plugin sends is its broker token, never Argo's.
    let w = World::new(Duration::from_secs(5)).await;
    w.fake.put_app(
        "argocd",
        "web",
        FakeAppSpec {
            sync: "OutOfSync".into(),
            ..live_spec()
        },
    );
    w.waits(&["web"]);
    let report = w.pass().await;
    assert_eq!(report.waiting, [key("web")]);
    // Why it waits is in the report, which the plugin logs.
    assert!(
        report.waiting_why[&key("web")].contains("awaiting auto-sync"),
        "{report:?}"
    );
    std::fs::write(&w.broker_token, "broker-token-2\n").unwrap();
    w.live("web");
    assert_eq!(w.pass().await.released, [key("web")]);

    let proxied = w.fb.lock().proxied.clone();
    let auth: Vec<&str> = proxied
        .iter()
        .map(|s| s.authorization.as_deref().unwrap_or(""))
        .collect();
    assert_eq!(
        auth,
        [
            "Bearer broker-token-1",
            "Bearer broker-token-1",
            "Bearer broker-token-2",
            "Bearer broker-token-2",
            "Bearer broker-token-2",
        ],
        "two reads a pass, the second pass after the rotation, then the resource tree for the view kept at release"
    );
    assert_eq!(
        proxied.last().map(|s| s.path.as_str()),
        Some("/api/v1/applications/web/resource-tree"),
        "the read after the answer is the resource tree"
    );
    let api = w.fb.lock().api.clone();
    assert!(
        api.iter()
            .all(|s| s.authorization.as_deref() == Some("Bearer api-token-1")),
        "{api:?}"
    );
    for s in proxied.iter().chain(api.iter()) {
        assert!(
            !s.authorization
                .as_deref()
                .unwrap_or("")
                .contains(ARGO_TOKEN),
            "the plugin sent the Argo token: {s:?}"
        );
    }
    // And the broker's credential is what Argo saw on every read.
    let argo = w.fake.requests();
    assert_eq!(argo.len(), 5);
    assert!(argo.iter().all(|r| r.authorized), "{argo:?}");
}

#[tokio::test]
async fn an_application_deleted_between_passes_leaves_the_wait_open() {
    // The plugin polls; it does not watch, so it sees no DELETED event. An
    // Application deleted between two passes reads as Argo's 404 on the
    // next one: the wait is not answered (an app-of-apps can create the
    // Application again) and stays open until it expires, or until the
    // Application is back and live.
    let w = World::new(Duration::from_secs(5)).await;
    w.fake.put_app(
        "argocd",
        "web",
        FakeAppSpec {
            sync: "OutOfSync".into(),
            ..live_spec()
        },
    );
    w.waits(&["web"]);
    assert_eq!(w.pass().await.waiting, [key("web")]);

    assert!(w.fake.delete_app("argocd", "web"));
    let report = w.pass().await;
    assert!(report.released.is_empty() && report.failed.is_empty() && report.waiting.is_empty());
    assert_eq!(report.errors.len(), 1, "{report:?}");
    assert!(
        report.errors[0].starts_with(&format!(
            "{}: reading `web`: broker answered 404",
            key("web")
        )),
        "{:?}",
        report.errors
    );
    assert!(w.answered_steps().is_empty());
    assert_eq!(w.pending_steps(), ["live-web"]);

    w.live("web");
    assert_eq!(w.pass().await.released, [key("web")]);
}

#[tokio::test]
async fn an_application_outside_argos_namespace_is_read_with_app_namespace() {
    // Apps in any namespace: `app: <namespace>/<name>`, as the argocd CLI
    // writes it, reads the Application with `?appNamespace=<namespace>`
    // (a query key manifest.json allows). A bare name sends none, and Argo
    // looks in its own namespace.
    let w = World::new(Duration::from_secs(5)).await;
    w.fake.put_app("team-a", "web", live_spec());
    w.live("api");
    w.fb.lock().pending = vec![
        wait("team-a/web", json!({ "app": "team-a/web", "image": IMAGE })),
        wait("api", json!({ "app": "api", "image": IMAGE })),
    ];
    let report = w.pass().await;
    assert_eq!(
        report.released,
        [key("team-a-web"), key("api")],
        "{report:?}"
    );
    let mut paths = proxied_paths(&w);
    paths.sort();
    assert_eq!(
        paths,
        [
            "/api/v1/applications/api",
            "/api/v1/applications/api/managed-resources",
            // Once, when the wait is answered: the step panel's snapshot.
            "/api/v1/applications/api/resource-tree",
            "/api/v1/applications/web/managed-resources?appNamespace=team-a",
            "/api/v1/applications/web/resource-tree?appNamespace=team-a",
            "/api/v1/applications/web?appNamespace=team-a",
        ]
    );
}

#[tokio::test]
async fn an_app_that_names_no_application_fails_without_a_read() {
    let bad = [
        "",
        ".",
        "..",
        "a/b/c",
        "/web",
        "team-a/",
        "./web",
        "team-a/..",
        "..",
    ];
    let w = World::new(Duration::from_secs(5)).await;
    w.fb.lock().pending = bad
        .iter()
        .enumerate()
        .map(|(i, app)| wait(&format!("bad{i}"), json!({ "app": app, "image": IMAGE })))
        .collect();
    let report = w.pass().await;
    assert_eq!(report.failed.len(), bad.len(), "{report:?}");
    assert!(proxied_paths(&w).is_empty(), "{:?}", proxied_paths(&w));
    for (_, body) in w.fb.lock().answers.iter() {
        assert_eq!(body["passed"], false);
        assert!(
            body["reason"]
                .as_str()
                .unwrap()
                .contains("is not an Argo CD Application name"),
            "{body}"
        );
    }
}

/// How many times the pass read `app`'s Application, and its managed
/// resources.
fn reads_of(w: &World, app: &str) -> (usize, usize) {
    let application = format!("/api/v1/applications/{app}");
    let managed = format!("{application}/managed-resources");
    let paths = proxied_paths(w);
    (
        paths.iter().filter(|p| **p == application).count(),
        paths.iter().filter(|p| **p == managed).count(),
    )
}

/// Synced and healthy, but its manifests render an older image: the wait
/// stays open and its answer needs the managed resources.
fn live_at_older_image() -> FakeAppSpec {
    FakeAppSpec {
        images: vec!["ghcr.io/acme/web:1.4.1".into()],
        ..live_spec()
    }
}

#[tokio::test]
async fn an_unchanged_application_costs_no_managed_resources_read_on_the_next_pass() {
    let w = World::new(Duration::from_secs(5)).await;
    w.fake.put_app("argocd", "web", live_at_older_image());
    w.waits(&["web"]);

    let first = w.pass().await;
    assert_eq!(first.waiting, [key("web")], "{first:?}");
    assert_eq!(reads_of(&w, "web"), (1, 1));

    let second = w.pass().await;
    assert_eq!(second, first, "the same answer from the reused read");
    assert_eq!(reads_of(&w, "web"), (2, 1), "the Application only");
    assert_eq!(w.fb.lock().notes.len(), 1, "the note is posted once");

    // The wait closes: what the plugin kept of it goes. A wait listed again
    // is read in full.
    w.fb.lock().pending.clear();
    assert_eq!(w.pass().await, PassReport::default());
    w.waits(&["web"]);
    assert_eq!(w.pass().await, first);
    assert_eq!(reads_of(&w, "web"), (3, 2));
}

#[tokio::test]
async fn a_status_only_change_reads_the_managed_resources_again() {
    // Argo moves `metadata.generation` only on a spec edit. A push to git
    // changes the revision Argo targets, a status field, as health and
    // sync are: the fake's changes leave the generation at 1, and each one
    // must still be read in full.
    let w = World::new(Duration::from_secs(5)).await;
    w.fake.put_app("argocd", "web", live_at_older_image());
    w.waits(&["web"]);
    w.pass().await;
    w.pass().await;
    assert_eq!(reads_of(&w, "web"), (2, 1));

    // Health only.
    w.fake.put_app(
        "argocd",
        "web",
        FakeAppSpec {
            health: "Progressing".into(),
            ..live_at_older_image()
        },
    );
    let report = w.pass().await;
    assert!(
        report.waiting_why[&key("web")].starts_with("progressing"),
        "{report:?}"
    );
    assert_eq!(reads_of(&w, "web"), (3, 2));

    // A new revision from git that renders the image: released with it.
    let pushed = "0b5d9e3a0b5d9e3a0b5d9e3a0b5d9e3a0b5d9e3a";
    w.fake.put_app(
        "argocd",
        "web",
        FakeAppSpec {
            revision: pushed.into(),
            ..live_spec()
        },
    );
    assert_eq!(w.pass().await.released, [key("web")]);
    assert_eq!(reads_of(&w, "web"), (4, 3));
    let answers = w.fb.lock().answers.clone();
    assert_eq!(answers.len(), 1, "{answers:?}");
    assert_eq!(answers[0].1["outputs"]["revision"], pushed);
}

#[tokio::test]
async fn a_reused_read_answers_as_a_fresh_one_and_only_for_its_bound_of_passes() {
    let w = World::new(Duration::from_secs(5)).await;
    w.fake.put_app("argocd", "web", live_at_older_image());
    w.waits(&["web"]);
    let fresh = w.pass().await;
    assert!(
        fresh.waiting_why[&key("web")].contains("ghcr.io/acme/web:1.4.1"),
        "{fresh:?}"
    );

    // The pass that read the managed resources and the ones after it
    // answer from one read, and then the next pass reads them again.
    let passes = PASSES_PER_MANAGED_READ as usize;
    for _ in 1..passes {
        assert_eq!(w.pass().await, fresh);
    }
    assert_eq!(reads_of(&w, "web"), (passes, 1));
    assert_eq!(w.pass().await, fresh);
    assert_eq!(reads_of(&w, "web"), (passes + 1, 2));
    assert!(w.answered_steps().is_empty());
}

#[tokio::test]
async fn a_fail_reason_is_cut_to_the_gate_apis_bound() {
    // Not an Application name (three parts), and long: the reason quotes it.
    let long = format!("a/{}/ü", "é".repeat(3000));
    let w = World::new(Duration::from_secs(5)).await;
    w.fb.lock().pending = vec![wait("long", json!({ "app": long, "image": IMAGE }))];
    let report = w.pass().await;
    assert_eq!(report.failed.len(), 1, "{report:?}");
    let answers = w.fb.lock().answers.clone();
    let reason = answers[0].1["reason"].as_str().unwrap().to_string();
    assert!(reason.len() <= 1024, "{} bytes", reason.len());
    assert!(
        reason.len() > 1000,
        "cut, not dropped: {} bytes",
        reason.len()
    );
}
