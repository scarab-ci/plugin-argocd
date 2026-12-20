//! The Argo CD Plugin (ADR-0072).
//!
//! It runs in its own Pod in the `scarab-plugins` namespace and can reach
//! only the CredentialBroker. It reads Argo CD through the broker's read
//! proxy, under the read rules `manifest.json` declares — the Argo token is
//! the broker's, never this process's (ADR-0072 §5).
//!
//! ADR-0074 removed the Deployment record this plugin used to report into.
//! What stays is library code a plugin will need to answer whether an
//! Application is live: the Argo CD API types ([`argo`]), the status rules
//! ([`assess`]), the rendered image set ([`version`]) and the broker client
//! ([`broker`]), one client per Argo CD the installation's `argocd` slot
//! holds ([`connections`]). The process checks it can reach both ([`standby`]) and,
//! when its installation resolves gates, answers its `wait-live` gates
//! ([`gates`], ADR-0076 §7). An installation that declares UI pages serves
//! the step panel below each `wait-live` step ([`ui`]): where the image is
//! on its way to the Pods ([`view`]), and, once the gate resolved, the view
//! it kept then ([`snapshot`]).
//!
//! This crate depends on no `scarab-*` crate: what it knows of Scarab is the
//! broker's HTTP contract.

pub mod argo;
pub mod assess;
pub mod broker;
pub mod config;
pub mod connections;
pub mod gates;
pub mod snapshot;
pub mod standby;
pub mod ui;
pub mod version;
pub mod view;

pub use config::Config;
pub use standby::run;
