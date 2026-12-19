//! What the plugin process does while Scarab has no work for it.
//!
//! ADR-0074 removed the Deployment record, and with it this plugin's reporter
//! loop. Until the plugin has actions to answer, its process only proves,
//! every [`Config::check_interval`], the two things it will need: the broker
//! knows who it is ([`Broker::whoami`]), and each Argo CD its `argocd` slot
//! holds answers through the broker's read proxy (`GET /api/version`, a
//! `manifest.json` read rule). The same `whoami` refreshes the list of
//! connections ([`Connections`]): a suspended one is not read.
//! Each check is logged; a failure is logged and retried at the next check,
//! never fatal — a killed installation answers 403 until the runtime scales
//! it to zero. An installation that resolves gates also answers its
//! `wait-live` waits ([`crate::gates`], ADR-0076 §7), and one that declares
//! UI pages serves the step panel on the endpoint port ([`crate::ui`]).

use tokio::sync::watch;

use std::collections::BTreeMap;

use crate::broker::{Broker, BrokerError, ConnectionName};
use crate::config::Config;
use crate::connections::Connections;
use crate::gates::{resolve_pass, GateApi, PassReport};
use crate::snapshot::Snapshots;
use crate::ui::{self, UiState};

/// What one check saw.
#[derive(Debug)]
pub struct Check {
    /// The installation the broker mapped this process's token to.
    pub installation: String,
    /// Each connection's Argo CD `/api/version` body, as read through the
    /// proxy, or why it could not be read. A suspended connection is not
    /// read.
    pub argocd_versions: BTreeMap<ConnectionName, Result<serde_json::Value, BrokerError>>,
    /// The connections not read because they are suspended.
    pub suspended: Vec<ConnectionName>,
}

/// One check: `whoami`, which refreshes `connections`, then each connection's
/// Argo CD version through the read proxy. Only `whoami` failing fails the
/// check: one Argo CD out of reach is reported in its entry.
pub async fn check(connections: &Connections) -> Result<Check, BrokerError> {
    let me = connections.refresh().await?;
    let mut argocd_versions = BTreeMap::new();
    for argo in connections.ready() {
        let version = argo.get("/api/version", &[]).await;
        argocd_versions.insert(argo.connection().clone(), version);
    }
    Ok(Check {
        installation: me.name,
        argocd_versions,
        suspended: connections.suspended(),
    })
}

/// Check now and every `cfg.check_interval` until `stop` turns true. With
/// an api token ([`Config::api_token_file`]), also answer the open
/// `wait-live` waits every `cfg.gate_interval` ([`crate::gates`]).
pub async fn run(cfg: Config, mut stop: watch::Receiver<bool>) -> Result<(), String> {
    let broker = Broker::new(&cfg.broker_url, cfg.token_file.clone(), cfg.request_timeout)?;
    let connections = Connections::new(broker);
    // The connections, before the panel serves: a failure is logged and
    // the first check reads them again.
    if let Err(e) = connections.refresh().await {
        tracing::warn!(error = %e, status = ?e.status(), "argocd: connections not read yet");
    }
    let snapshot_dir = cfg.data_dir.as_ref().map(|d| d.join("snapshots")).filter(|dir| {
        std::fs::create_dir_all(dir)
            .inspect_err(|e| {
                tracing::warn!(error = %e, dir = %dir.display(), "argocd: snapshots kept in memory only")
            })
            .is_ok()
    });
    let snapshots = Snapshots::new(snapshot_dir);
    let api = cfg
        .api_token_file
        .clone()
        .map(|file| GateApi::new(&cfg.broker_url, file, cfg.request_timeout))
        .transpose()?
        .map(|api| api.with_snapshots(snapshots.clone()));
    if let Some(port) = cfg.endpoint_port {
        let state = UiState::new(connections.clone(), snapshots.clone());
        let stop = stop.clone();
        // The panel is a view: if it cannot serve, the gates still run.
        tokio::spawn(async move {
            if let Err(e) = ui::serve(port, state, stop).await {
                tracing::error!(error = %e, "argocd: the step panel is not served");
            }
        });
    }
    let tick = match &api {
        Some(_) => cfg.gate_interval.min(cfg.check_interval),
        None => cfg.check_interval,
    };
    let mut last_check: Option<std::time::Instant> = None;
    // Each open wait's last reason, and why each wait left unread is, so a
    // wait is logged when its reason changes, not every pass.
    let mut waiting_why = BTreeMap::<String, String>::new();
    let mut held_why = BTreeMap::<String, String>::new();
    loop {
        if last_check.is_none_or(|t| t.elapsed() >= cfg.check_interval) {
            last_check = Some(std::time::Instant::now());
            match check(&connections).await {
                Ok(c) => {
                    for (connection, version) in &c.argocd_versions {
                        match version {
                            Ok(v) => tracing::info!(
                                installation = %c.installation,
                                %connection,
                                argocd_version = %v,
                                "argocd: broker and Argo CD reachable"
                            ),
                            Err(e) => tracing::warn!(
                                %connection,
                                error = %e,
                                status = ?e.status(),
                                "argocd: Argo CD not reachable"
                            ),
                        }
                    }
                    if c.argocd_versions.is_empty() {
                        tracing::warn!(
                            installation = %c.installation,
                            suspended = ?c.suspended,
                            "argocd: no connection to read"
                        );
                    }
                }
                Err(e) => tracing::warn!(error = %e, status = ?e.status(), "argocd: check failed"),
            }
        }
        if let Some(api) = &api {
            match gates_once(&connections, api).await {
                Ok(r) => {
                    for e in &r.errors {
                        tracing::warn!(error = %e, "argocd: a gate wait was not answered");
                    }
                    if !(r.released.is_empty() && r.failed.is_empty()) {
                        tracing::info!(released = ?r.released, failed = ?r.failed, "argocd: gates answered");
                    }
                    for (gate, why) in &r.waiting_why {
                        if waiting_why.get(gate) != Some(why) {
                            tracing::info!(%gate, %why, "argocd: gate waiting");
                        }
                    }
                    waiting_why = r.waiting_why;
                    for (gate, why) in &r.held {
                        if held_why.get(gate) != Some(why) {
                            tracing::warn!(%gate, %why, "argocd: gate wait not read");
                        }
                    }
                    held_why = r.held;
                }
                Err(e) => {
                    tracing::warn!(error = %e, status = ?e.status(), "argocd: gate pass failed")
                }
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(tick) => {}
            _ = stop.changed() => {}
        }
        if *stop.borrow() {
            return Ok(());
        }
    }
}

/// One gate pass in the installation's own org, which the broker names. The
/// same `whoami` refreshes `connections`, so a connection bound, suspended or
/// resumed since the last pass counts in this one.
pub async fn gates_once(
    connections: &Connections,
    api: &GateApi,
) -> Result<PassReport, BrokerError> {
    let me = connections.refresh().await?;
    resolve_pass(connections, api, &me.org).await
}
