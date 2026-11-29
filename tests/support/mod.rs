//! What the plugin's tests share: the fake Argo CD and a fake of core's
//! broker listener in front of it. Each test binary uses part of it.
#![allow(dead_code)]

pub mod fake_argocd;

pub mod fake_broker;
