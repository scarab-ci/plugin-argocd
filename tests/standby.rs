//! The plugin's own check ([`scarab_plugin_argocd::standby::check`]) and
//! loop ([`scarab_plugin_argocd::standby::run`]) against the fake broker
//! (`tests/support/fake_broker.rs`): it reaches the broker as itself and
//! Argo CD through the read proxy, and a killed installation does not end
//! the loop.

mod support;

use std::time::Duration;

use serde_json::json;
use tokio::sync::watch;

use scarab_plugin_argocd::broker::{Broker, ConnectionName};
use scarab_plugin_argocd::connections::Connections;
use scarab_plugin_argocd::{standby, Config};
use support::fake_argocd::FakeArgo;
use support::fake_broker::{token_file, FakeBroker, ARGO_TOKEN, INSTALLATION};

const BROKER_TOKEN: &str = "broker-token-1";

struct World {
    fake: FakeArgo,
    fb: FakeBroker,
    base: String,
    token_file: std::path::PathBuf,
}

async fn world() -> World {
    let fake = FakeArgo::new(Some(ARGO_TOKEN.into()));
    let (base, fb) = FakeBroker::start(&fake).await;
    World {
        fake,
        fb,
        base,
        token_file: token_file("broker", BROKER_TOKEN),
    }
}

impl World {
    fn connections(&self) -> Connections {
        Connections::new(
            Broker::new(&self.base, self.token_file.clone(), Duration::from_secs(5)).unwrap(),
        )
    }

    fn whoami_calls(&self) -> usize {
        self.fb
            .lock()
            .requests
            .iter()
            .filter(|s| s.path == "/_scarab/plugin/v1/whoami")
            .count()
    }

    /// Every Argo request came through the broker with the bound credential,
    /// and the plugin sent its own token, never Argo's.
    fn finish(self) {
        for r in self.fake.requests() {
            assert!(r.authorized, "{r:?} reached Argo without the credential");
        }
        for s in self.fb.lock().requests.iter() {
            assert_eq!(
                s.authorization.as_deref(),
                Some(format!("Bearer {BROKER_TOKEN}").as_str()),
                "{s:?}"
            );
        }
    }
}

/// The installation the broker maps the token to, and Argo CD's version read
/// through the proxy with the broker's credential: the two things the plugin
/// checks on every interval.
#[tokio::test]
async fn the_plugin_reaches_the_broker_as_itself_and_argo_through_the_proxy() {
    let w = world().await;
    let check = standby::check(&w.connections())
        .await
        .expect("a passing check");
    assert_eq!(check.installation, INSTALLATION);
    let default = ConnectionName::parse("default").unwrap();
    assert_eq!(
        check.argocd_versions[&default].as_ref().unwrap()["Version"],
        json!("v2.13.0+fake")
    );
    let argo = w.fake.requests();
    assert_eq!(argo.len(), 1, "{argo:?}");
    assert!(
        argo[0].path_and_query.starts_with("/api/version"),
        "{argo:?}"
    );
    assert_eq!(w.fb.proxied_paths(), ["/api/version"]);
    w.finish();
}

/// The kill switch: from the next request the broker answers 403, and the
/// plugin's loop logs it and keeps checking rather than exit. The runtime,
/// not the plugin, stops the workload.
#[tokio::test]
async fn a_killed_installation_is_refused_and_the_loop_survives_it() {
    let w = world().await;
    w.fb.kill();
    let err = standby::check(&w.connections())
        .await
        .expect_err("a killed installation is refused");
    assert_eq!(err.status(), Some(403), "{err}");

    let before = w.whoami_calls();
    let mut cfg = Config::new(&w.base, &w.token_file);
    cfg.check_interval = Duration::from_millis(20);
    cfg.request_timeout = Duration::from_secs(5);
    let (stop, rx) = watch::channel(false);
    let task = tokio::spawn(standby::run(cfg, rx));
    // Two refused checks, so the loop went on after the first.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while w.whoami_calls() < before + 2 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        w.whoami_calls() >= before + 2,
        "the loop checked again after a refusal: {} whoami calls",
        w.whoami_calls() - before
    );
    assert!(!task.is_finished(), "a refused check is not fatal");
    stop.send(true).unwrap();
    tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("the loop stops on its signal")
        .unwrap()
        .expect("a clean stop");
    assert!(
        w.fake.requests().is_empty(),
        "nothing reached Argo once killed"
    );
    w.finish();
}
