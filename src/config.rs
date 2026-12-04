//! The plugin's configuration, from its environment.
//!
//! Core sets two variables on a Plugin Pod (ADR-0072 §9, slice d2's
//! `plugin_env`), last, so no config value can re-aim them:
//! `SCARAB_BROKER_URL` and `SCARAB_BROKER_TOKEN_FILE`. An installation
//! approved to resolve gates also gets `SCARAB_API_TOKEN_FILE` (ADR-0076 §7):
//! with it, the plugin answers its `wait-live` gates. An installation whose
//! manifest declares UI pages gets `SCARAB_ENDPOINT_PORT`: with it, the
//! plugin serves its step panel ([`crate::ui`]).
//!
//! One variable is the admin's: `ARGOCD_UI_URL` (a manifest config key),
//! the address people open Argo CD at, for the panel's "Open in Argo CD".

use std::path::PathBuf;
use std::time::Duration;

/// Where the installation's storage is mounted when it has some (core's
/// default mount path). The plugin keeps the step panel's snapshots there
/// when the directory exists.
pub const DEFAULT_DATA_DIR: &str = "/data";

/// Where the kubelet projects the broker token (slice d2's
/// `BROKER_TOKEN_DIR`/`BROKER_TOKEN_FILE`), if the env does not say.
pub const DEFAULT_TOKEN_FILE: &str = "/var/run/secrets/scarab/broker/token";

#[derive(Debug, Clone)]
pub struct Config {
    /// The broker, by IP (a Plugin has no DNS).
    pub broker_url: String,
    pub token_file: PathBuf,
    /// How often the plugin checks it can still reach the broker and Argo CD.
    pub check_interval: Duration,
    /// The `scarab-api` token file, when the installation resolves gates.
    pub api_token_file: Option<PathBuf>,
    /// How often the plugin asks for its open gate waits.
    pub gate_interval: Duration,
    /// Every request.
    pub request_timeout: Duration,
    /// The port to serve the step panel on, when core set one.
    pub endpoint_port: Option<u16>,
    /// Argo CD's web address, without a trailing `/`, for links.
    pub argocd_ui_url: Option<String>,
    /// Where the panel's snapshots are written, when the installation has
    /// storage.
    pub data_dir: Option<PathBuf>,
}

impl Config {
    /// The production defaults around a broker URL and token file.
    pub fn new(broker_url: impl Into<String>, token_file: impl Into<PathBuf>) -> Self {
        Self {
            broker_url: broker_url.into(),
            token_file: token_file.into(),
            check_interval: Duration::from_secs(60),
            api_token_file: None,
            gate_interval: Duration::from_secs(15),
            request_timeout: Duration::from_secs(30),
            endpoint_port: None,
            argocd_ui_url: None,
            data_dir: None,
        }
    }

    pub fn from_env() -> Result<Self, String> {
        let mut cfg = Self::from_lookup(|k| std::env::var(k).ok())?;
        let data = PathBuf::from(DEFAULT_DATA_DIR);
        cfg.data_dir = data.is_dir().then_some(data);
        Ok(cfg)
    }

    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let set = |k: &str| {
            get(k)
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };
        let broker_url = set("SCARAB_BROKER_URL").ok_or("SCARAB_BROKER_URL is not set")?;
        let lower = broker_url.to_ascii_lowercase();
        if !(lower.starts_with("http://") || lower.starts_with("https://")) {
            return Err(format!(
                "SCARAB_BROKER_URL must be an http(s) URL, got {broker_url:?}"
            ));
        }
        let token_file =
            set("SCARAB_BROKER_TOKEN_FILE").unwrap_or_else(|| DEFAULT_TOKEN_FILE.into());
        let mut cfg = Self::new(broker_url, token_file);
        cfg.api_token_file = set("SCARAB_API_TOKEN_FILE").map(PathBuf::from);
        cfg.endpoint_port = match set("SCARAB_ENDPOINT_PORT") {
            Some(p) => Some(
                p.parse::<u16>()
                    .ok()
                    .filter(|p| *p != 0)
                    .ok_or_else(|| format!("SCARAB_ENDPOINT_PORT must be a port, got {p:?}"))?,
            ),
            None => None,
        };
        // A link only: a bad value drops the link and nothing else.
        cfg.argocd_ui_url = set("ARGOCD_UI_URL").and_then(|u| {
            let lower = u.to_ascii_lowercase();
            let ok = (lower.starts_with("https://") || lower.starts_with("http://"))
                && !u.chars().any(|c| c.is_whitespace() || c.is_control());
            if !ok {
                tracing::warn!(value = %u, "argocd: ARGOCD_UI_URL is not an http(s) URL; no links");
            }
            ok.then(|| u.trim_end_matches('/').to_string())
        });
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_env_names_the_broker_and_the_defaults_fill_the_rest() {
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |k: &str| {
                pairs
                    .iter()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| v.to_string())
            }
        };
        assert!(Config::from_lookup(env(&[])).is_err());
        assert!(Config::from_lookup(env(&[("SCARAB_BROKER_URL", "10.0.0.1:8090")])).is_err());
        let cfg =
            Config::from_lookup(env(&[("SCARAB_BROKER_URL", "http://10.0.0.1:8090")])).unwrap();
        assert_eq!(cfg.token_file, PathBuf::from(DEFAULT_TOKEN_FILE));
        assert_eq!(cfg.api_token_file, None);
        let cfg = Config::from_lookup(env(&[
            ("SCARAB_BROKER_URL", "http://10.0.0.1:8090"),
            (
                "SCARAB_API_TOKEN_FILE",
                "/var/run/secrets/scarab/broker/api-token",
            ),
        ]))
        .unwrap();
        assert_eq!(
            cfg.api_token_file,
            Some(PathBuf::from("/var/run/secrets/scarab/broker/api-token"))
        );
        assert_eq!((cfg.endpoint_port, cfg.argocd_ui_url), (None, None));
        let cfg = Config::from_lookup(env(&[
            ("SCARAB_BROKER_URL", "http://10.0.0.1:8090"),
            ("SCARAB_ENDPOINT_PORT", "8080"),
            ("ARGOCD_UI_URL", "https://argocd.example.com/"),
        ]))
        .unwrap();
        assert_eq!(cfg.endpoint_port, Some(8080));
        assert_eq!(
            cfg.argocd_ui_url.as_deref(),
            Some("https://argocd.example.com")
        );
        let bad_link = Config::from_lookup(env(&[
            ("SCARAB_BROKER_URL", "http://10.0.0.1:8090"),
            ("ARGOCD_UI_URL", "javascript:alert(1)"),
        ]))
        .unwrap();
        assert_eq!(bad_link.argocd_ui_url, None);
        assert!(Config::from_lookup(env(&[
            ("SCARAB_BROKER_URL", "http://10.0.0.1:8090"),
            ("SCARAB_ENDPOINT_PORT", "eighty"),
        ]))
        .is_err());
    }
}
