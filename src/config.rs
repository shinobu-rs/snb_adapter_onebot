use std::collections::HashSet;
use std::net::SocketAddr;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use tokio_tungstenite::tungstenite::http::{HeaderValue, Uri};
use url::Url;

#[derive(Clone, Copy, PartialEq, Eq, Deserialize)]
pub(crate) enum Protocol {
    #[serde(rename = "11")]
    V11,
    #[serde(rename = "12")]
    V12,
}

#[derive(Clone, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub(crate) enum Transport {
    Forward {
        url: String,
        #[serde(default = "default_reconnect_interval")]
        reconnect_interval_ms: u64,
    },
    Reverse {
        listen: SocketAddr,
        #[serde(default = "default_path")]
        path: String,
    },
    Http {
        api_url: String,
        #[serde(default)]
        webhook_listen: Option<SocketAddr>,
        #[serde(default = "default_path")]
        webhook_path: String,
        #[serde(default)]
        secret: String,
    },
}

fn default_reconnect_interval() -> u64 {
    3000
}

fn default_path() -> String {
    "/".into()
}

fn default_emit_meta_events() -> bool {
    true
}

fn default_command_prefixes() -> Vec<String> {
    vec!["/".into()]
}

#[derive(Clone, Deserialize)]
pub(crate) struct Connection {
    pub(crate) name: String,
    pub(crate) version: Protocol,
    #[serde(flatten)]
    pub(crate) transport: Transport,
    #[serde(default)]
    pub(crate) access_token: String,
    #[serde(default)]
    pub(crate) admin_users: HashSet<String>,
    #[serde(default)]
    pub(crate) group_admins_are_admins: bool,
    #[serde(default = "default_emit_meta_events")]
    pub(crate) emit_meta_events: bool,
    #[serde(default = "default_command_prefixes")]
    pub(crate) command_prefixes: Vec<String>,
    #[serde(default)]
    pub(crate) require_mention_in_group: bool,
    pub(crate) platform: Option<String>,
    pub(crate) self_id: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct Config {
    pub(crate) connections: Vec<Connection>,
}

impl Config {
    pub(crate) fn parse(input: &str) -> Result<Self> {
        // TOML errors can contain a source line, including its access token.
        let config: Self = toml::from_str(input).map_err(|error| match error.span() {
            Some(span) => anyhow::anyhow!("invalid OneBot TOML at byte {}", span.start),
            None => anyhow::anyhow!("invalid OneBot TOML"),
        })?;
        ensure!(
            !config.connections.is_empty(),
            "configure at least one connection"
        );
        let mut names = HashSet::new();
        let mut listeners = HashSet::new();
        for connection in &config.connections {
            ensure!(
                !connection.name.trim().is_empty(),
                "connection name is empty"
            );
            ensure!(
                names.insert(&connection.name),
                "duplicate connection name: {}",
                connection.name
            );
            connection
                .validate()
                .with_context(|| format!("connection {}", connection.name))?;
            match &connection.transport {
                Transport::Reverse { listen, .. } => {
                    ensure!(
                        listeners.insert(*listen),
                        "duplicate reverse listen address: {listen}"
                    );
                }
                Transport::Http {
                    webhook_listen: Some(listen),
                    ..
                } => {
                    ensure!(
                        listeners.insert(*listen),
                        "duplicate webhook listen address: {listen}"
                    );
                }
                _ => {}
            }
        }
        Ok(config)
    }
}

impl Connection {
    fn validate(&self) -> Result<()> {
        if !self.access_token.is_empty() {
            HeaderValue::from_str(&format!("Bearer {}", self.access_token))
                .context("invalid access_token")?;
        }
        ensure!(
            matches!(
                (&self.self_id, &self.platform),
                (None, None) | (Some(_), Some(_))
            ) && self.self_id.as_ref().is_none_or(|id| !id.trim().is_empty())
                && self
                    .platform
                    .as_ref()
                    .is_none_or(|platform| !platform.trim().is_empty()),
            "platform and self_id must be set together with nonempty values"
        );
        ensure!(
            self.version == Protocol::V12 || self.self_id.is_none(),
            "platform and self_id apply only to OneBot 12"
        );
        match &self.transport {
            Transport::Forward {
                url,
                reconnect_interval_ms,
            } => {
                let parsed = Url::parse(url).context("invalid WebSocket URL")?;
                ensure!(
                    matches!(parsed.scheme(), "ws" | "wss")
                        && parsed.host().is_some()
                        && parsed.fragment().is_none()
                        && parsed.username().is_empty()
                        && parsed.password().is_none(),
                    "expected a ws:// or wss:// URL without userinfo or a fragment"
                );
                ensure!(
                    (1..=3_600_000).contains(reconnect_interval_ms),
                    "reconnect_interval_ms must be between 1 and 3600000"
                );
            }
            Transport::Reverse { listen, path } => {
                validate_path(path, "reverse WebSocket path")?;
                ensure!(
                    listen.ip().is_loopback() || !self.access_token.is_empty(),
                    "a non-loopback reverse listener requires access_token"
                );
            }
            Transport::Http {
                api_url,
                webhook_listen,
                webhook_path,
                secret,
            } => {
                let parsed = Url::parse(api_url).context("invalid HTTP api_url")?;
                ensure!(
                    matches!(parsed.scheme(), "http" | "https")
                        && parsed.host().is_some()
                        && parsed.fragment().is_none()
                        && parsed.username().is_empty()
                        && parsed.password().is_none(),
                    "expected an http:// or https:// api_url without userinfo or a fragment"
                );
                if let Some(listen) = webhook_listen {
                    validate_path(webhook_path, "webhook_path")?;
                    ensure!(
                        listen.ip().is_loopback()
                            || !self.access_token.is_empty()
                            || !secret.is_empty(),
                        "a non-loopback webhook listener requires access_token or secret"
                    );
                }
            }
        }
        Ok(())
    }
}

fn validate_path(path: &str, label: &str) -> Result<()> {
    let uri = path
        .parse::<Uri>()
        .with_context(|| format!("invalid {label}"))?;
    ensure!(
        path.starts_with('/') && uri.path() == path && uri.query().is_none(),
        "{label} must start with / and have no query"
    );
    Ok(())
}
