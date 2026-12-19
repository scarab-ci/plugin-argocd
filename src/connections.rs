//! The Argo CDs this installation reads: the connections bound in its
//! `argocd` slot, as `whoami` last listed them (ADR 0097).
//!
//! The plugin reads the list at start-up and again on each check and each
//! gate pass ([`Connections::refresh`]), and keeps one [`Argo`] client per
//! connection. A suspended connection gets no client: the broker would
//! refuse its calls, so the plugin makes none until an org admin resumes it.
//! A name `whoami` lists that is not a DNS-1123 label is skipped, so no name
//! the plugin did not check reaches a broker path.
//!
//! Every lookup is by the name a wait or a panel request chose. A name the
//! list does not hold is never sent to another connection.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

use crate::broker::{
    Argo, Broker, BrokerError, ConnectionName, WhoAmI, ARGOCD_SLOT, DEFAULT_CONNECTION,
};

/// What the list says of one name.
#[derive(Clone)]
pub enum Lookup {
    /// Bound and not suspended: read it with this client.
    Ready(Argo),
    /// Bound, and suspended.
    Suspended,
    /// Not bound in the slot, as far as the last `whoami` says.
    Unknown,
}

/// The `argocd` connections, shared by the checks, the gate pass and the
/// step panel.
#[derive(Clone)]
pub struct Connections {
    broker: Broker,
    /// `None` until a `whoami` answered.
    known: Arc<RwLock<Option<Known>>>,
}

/// Each connection's client, or `None` while it is suspended.
type Known = BTreeMap<ConnectionName, Option<Argo>>;

/// The connection a choice names: `default` when it names none.
pub fn chosen(connections: Option<&BTreeMap<String, String>>) -> &str {
    connections
        .and_then(|c| c.get(ARGOCD_SLOT))
        .map_or(DEFAULT_CONNECTION, String::as_str)
}

impl Connections {
    /// No connections yet: [`Connections::refresh`] reads them.
    pub fn new(broker: Broker) -> Self {
        Self {
            broker,
            known: Arc::default(),
        }
    }

    /// Ask the broker who this installation is, and keep the connections it
    /// lists.
    pub async fn refresh(&self) -> Result<WhoAmI, BrokerError> {
        let me = self.broker.whoami().await?;
        self.update(&me);
        Ok(me)
    }

    /// Keep the connections `me` lists in the `argocd` slot.
    fn update(&self, me: &WhoAmI) {
        let mut next = BTreeMap::new();
        for c in me.connections.get(ARGOCD_SLOT).into_iter().flatten() {
            match ConnectionName::parse(&c.name) {
                Ok(name) => {
                    let client = (!c.suspended).then(|| self.broker.argocd(&name));
                    next.insert(name, client);
                }
                Err(e) => {
                    tracing::warn!(error = %e, "argocd: a connection whoami lists is skipped")
                }
            }
        }
        *self.known.write().unwrap_or_else(|p| p.into_inner()) = Some(next);
    }

    /// The client of connection `name`, or why there is none.
    pub fn get(&self, name: &str) -> Lookup {
        let known = self.known.read().unwrap_or_else(|p| p.into_inner());
        let Ok(name) = ConnectionName::parse(name) else {
            return Lookup::Unknown;
        };
        match known.as_ref().and_then(|k| k.get(&name)) {
            Some(Some(client)) => Lookup::Ready(client.clone()),
            Some(None) => Lookup::Suspended,
            None => Lookup::Unknown,
        }
    }

    /// Every connection that is not suspended, by name.
    pub fn ready(&self) -> Vec<Argo> {
        let known = self.known.read().unwrap_or_else(|p| p.into_inner());
        known
            .iter()
            .flat_map(|k| k.values())
            .flatten()
            .cloned()
            .collect()
    }

    /// Every suspended connection, by name.
    pub fn suspended(&self) -> Vec<ConnectionName> {
        let known = self.known.read().unwrap_or_else(|p| p.into_inner());
        known
            .iter()
            .flat_map(|k| k.iter())
            .filter(|(_, c)| c.is_none())
            .map(|(n, _)| n.clone())
            .collect()
    }
}
