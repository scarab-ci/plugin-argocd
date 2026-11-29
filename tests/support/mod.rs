//! What the plugin's tests share: the fake Argo CD and a fake of core's
//! broker listener in front of it. Each test binary uses part of it.
#![allow(dead_code)]

// The server `just test e2e` drives as Argo CD, the same file.
#[path = "../../src/bin/fake-argocd/server.rs"]
pub mod fake_argocd;

pub mod fake_broker;
