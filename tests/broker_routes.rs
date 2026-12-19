//! What the plugin asks of the broker, observed: a check and a gate pass run
//! against the fake broker (`tests/support/fake_broker.rs`), which records
//! every request whatever its route. Each request must be a route of
//! `fixtures/broker_routes.json`, and each route there must be used. Core
//! keeps a copy of that file and checks its broker serves every entry, so a
//! route the plugin starts to call, or core stops serving, fails one side.

mod support;

use std::collections::BTreeSet;
use std::time::Duration;

use serde_json::{json, Value};

use scarab_plugin_argocd::broker::Broker;
use scarab_plugin_argocd::connections::Connections;
use scarab_plugin_argocd::gates::GateApi;
use scarab_plugin_argocd::standby;
use support::fake_argocd::{FakeAppSpec, FakeArgo};
use support::fake_broker::{pending_gate, token_file, FakeBroker, Seen, ARGO_TOKEN};

const IMAGE: &str = "ghcr.io/acme/web:1.4.2";

/// The fixture's routes: `(method, path template)`.
fn routes() -> Vec<(String, String)> {
    let v: Value = serde_json::from_str(include_str!("fixtures/broker_routes.json")).unwrap();
    v.as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["method"].as_str().unwrap().to_string(),
                r["path"].as_str().unwrap().to_string(),
            )
        })
        .collect()
}

/// Does `path` fill `template`? A `{name}` segment takes one non-empty
/// segment; a last `{*name}` segment takes one or more.
fn fills(template: &str, path: &str) -> bool {
    let t: Vec<&str> = template.split('/').collect();
    let p: Vec<&str> = path.split('/').collect();
    if t.last().is_some_and(|s| s.starts_with("{*")) {
        let fixed = t.len() - 1;
        return p.len() > fixed
            && p[fixed..].iter().all(|s| !s.is_empty())
            && segments_fill(&t[..fixed], &p[..fixed]);
    }
    t.len() == p.len() && segments_fill(&t, &p)
}

fn segments_fill(t: &[&str], p: &[&str]) -> bool {
    t.iter()
        .zip(p)
        .all(|(t, p)| (t.starts_with('{') && !p.is_empty()) || t == p)
}

/// The fixture route a request the broker saw is.
fn route_of(seen: &Seen) -> (String, String) {
    routes()
        .into_iter()
        .find(|(m, t)| *m == seen.method && fills(t, &seen.path))
        .unwrap_or_else(|| {
            panic!(
                "{} {} is not a route of fixtures/broker_routes.json",
                seen.method, seen.path
            )
        })
}

#[test]
fn the_route_matcher_reads_core_route_syntax() {
    assert!(fills(
        "/v1/runs/{id}/gates/{step}/release",
        "/v1/runs/r1/gates/live/release"
    ));
    assert!(!fills(
        "/v1/runs/{id}/gates/{step}/release",
        "/v1/runs/r1/gates//release"
    ));
    assert!(!fills(
        "/v1/runs/{id}/gates/{step}/release",
        "/v1/runs/r1/gates/a/b/release"
    ));
    let proxy = "/_scarab/plugin/v1/slots/argocd/connections/{name}/{*rest}";
    assert!(fills(
        proxy,
        "/_scarab/plugin/v1/slots/argocd/connections/qa/api/version"
    ));
    assert!(!fills(
        proxy,
        "/_scarab/plugin/v1/slots/argocd/connections/qa"
    ));
    assert!(!fills(
        proxy,
        "/_scarab/plugin/v1/slots/other/connections/qa/api/version"
    ));
    assert!(
        !fills(proxy, "/_scarab/plugin/v1/connections/argocd/api/version"),
        "the short route for `default` is not the plugin's"
    );
}

#[tokio::test]
async fn every_broker_call_of_a_check_and_a_gate_pass_is_a_route_of_the_fixture() {
    let fake = FakeArgo::new(Some(ARGO_TOKEN.into()));
    let (base, fb) = FakeBroker::start(&fake).await;
    let live = FakeAppSpec {
        revision: "abc123".into(),
        images: vec![IMAGE.into()],
        sync: "Synced".into(),
        health: "Healthy".into(),
        ..Default::default()
    };
    fake.put_app("argocd", "web", live.clone());
    fake.put_app(
        "argocd",
        "api",
        FakeAppSpec {
            sync: "OutOfSync".into(),
            ..live
        },
    );
    let inputs = |app: &str| json!({ "app": app, "image": IMAGE });
    fb.lock().pending = vec![
        pending_gate("r1", "live-web", "live-web", "a1", inputs("web")),
        pending_gate("r1", "live-api", "live-api", "a2", inputs("api")),
    ];
    let timeout = Duration::from_secs(5);
    let broker = Broker::new(&base, token_file("broker", "broker-token-1"), timeout).unwrap();
    let connections = Connections::new(broker);
    let api = GateApi::new(&base, token_file("api", "api-token-1"), timeout).unwrap();

    standby::check(&connections).await.expect("a passing check");
    let report = standby::gates_once(&connections, &api).await.unwrap();
    assert_eq!(report.released, ["r1/live-web"], "{report:?}");
    assert_eq!(report.waiting, ["r1/live-api"], "{report:?}");

    let seen = fb.lock().requests.clone();
    let used: BTreeSet<(String, String)> = seen.iter().map(route_of).collect();
    let listed: BTreeSet<(String, String)> = routes().into_iter().collect();
    assert_eq!(used, listed, "every route of the fixture is used");
}
