mod config;
mod cq;
mod protocol;
mod transport;

use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::{Arc, Mutex, mpsc as std_mpsc};

use anyhow::{Context, Result};
use snb_core::adapter::{Adapter, AdapterRequest, AdapterResponse, run_async};
use snb_core::context::{self, BotContext};
use snb_core::event::{Event, EventType};
use snb_core::plugin::{PluginType, SnbPlugin, Version};
use snb_macros::plugin;
use tokio::sync::{mpsc, watch};

use config::{Config, Connection};
use transport::Outgoing;

const NAME: &str = "onebot";
const DEFAULT_CONFIG: &str = include_str!("../config.example.toml");

#[plugin]
pub struct OneBotPlugin;

impl SnbPlugin for OneBotPlugin {
    fn new() -> Self {
        Self
    }

    fn name(&self) -> &str {
        NAME
    }

    fn version(&self) -> Version {
        Version {
            major: 0,
            minor: 2,
            patch: 0,
        }
    }

    fn plugin_type(&self) -> PluginType {
        PluginType::Adapter
    }

    fn on_load(&mut self, bot: Arc<dyn BotContext>) {
        context::set_bot(bot.clone());
        context::set_plugin(NAME);
        let path = Path::new("config.toml");
        let config = match context::plugin().load_config(path) {
            Ok(text) => Config::parse(&text),
            Err(error) if error.kind() == ErrorKind::NotFound => {
                match context::plugin().write_config(path, DEFAULT_CONFIG) {
                    Ok(()) => log::info!(
                        "created configs/onebot/config.toml; configure it and reload the plugin"
                    ),
                    Err(error) => log::error!("could not create OneBot configuration: {error}"),
                }
                return;
            }
            Err(error) => Err(error.into()),
        };
        match config {
            Ok(config) => bot.register_adapter(
                NAME,
                Arc::new(OneBotAdapter {
                    config,
                    routes: Arc::new(Mutex::new(HashMap::new())),
                    stop: watch::channel(false).0,
                }),
            ),
            Err(error) => log::error!("could not load OneBot configuration: {error:#}"),
        }
    }

    fn on_unload(&mut self) {
        // The host has already stopped and drained the adapter.
    }
}

pub(crate) struct RouteEntry {
    pub(crate) id: u64,
    pub(crate) tx: mpsc::Sender<Outgoing>,
}

pub(crate) type Routes = Arc<Mutex<HashMap<String, RouteEntry>>>;

struct OneBotAdapter {
    config: Config,
    routes: Routes,
    stop: watch::Sender<bool>,
}

impl OneBotAdapter {
    fn select_connection(&self, explicit_name: Option<&str>) -> Result<&Connection> {
        match explicit_name {
            Some(name) => self
                .config
                .connections
                .iter()
                .find(|connection| connection.name == name)
                .with_context(|| format!("unknown OneBot connection: {name}")),
            None => match self.config.connections.as_slice() {
                [connection] => Ok(connection),
                _ => anyhow::bail!(
                    "set connection name (Chat::extra[onebot_connection] or AdapterRequest::connection) to select a OneBot connection"
                ),
            },
        }
    }

    fn route_sender(&self, connection_name: &str) -> Result<mpsc::Sender<Outgoing>> {
        self.routes
            .lock()
            .unwrap()
            .get(connection_name)
            .map(|entry| entry.tx.clone())
            .with_context(|| format!("OneBot connection {connection_name} is offline"))
    }
}

impl Adapter for OneBotAdapter {
    fn run(&self, bot: Arc<dyn BotContext>) {
        run_async(async {
            let mut stop = self.stop.subscribe();
            let connections = self
                .config
                .connections
                .iter()
                .map(|connection| transport::run(connection, bot.clone(), &self.routes));
            tokio::select! {
                biased;
                _ = stop.wait_for(|stopped| *stopped) => {}
                _ = futures_util::future::join_all(connections) => {}
            }
        });
    }

    fn stop(&self) {
        self.stop.send_replace(true);
    }

    fn send(&self, event: &Event) -> Result<()> {
        let explicit_name = event
            .message
            .as_ref()
            .and_then(|m| m.chat.extra.get(protocol::CONNECTION).cloned())
            .or_else(|| event.extra.get(protocol::CONNECTION).cloned())
            .or_else(|| {
                if let EventType::Other(kind) = &event.event_type
                    && kind == protocol::ACTION_EVENT_KIND
                {
                    serde_json::from_str::<serde_json::Value>(&event.data)
                        .ok()
                        .and_then(|v| v["connection"].as_str().map(str::to_owned))
                } else {
                    None
                }
            });
        let connection = self.select_connection(explicit_name.as_deref())?;
        let plan = protocol::plan_outgoing(connection, event)?;
        let is_action =
            matches!(&event.event_type, EventType::Other(k) if k == protocol::ACTION_EVENT_KIND);
        let sent = (event.event_type == EventType::Message)
            .then(|| {
                event.message.as_ref().map(|message| transport::Sent {
                    chat: message.chat.clone(),
                    request_id: message.id.clone(),
                    reply_plugin: event.reply_plugin.clone(),
                    delete_after: message.delete_after,
                })
            })
            .flatten();
        let raw_reply_plugin = is_action.then(|| event.reply_plugin.clone()).flatten();
        let sender = self.route_sender(&connection.name)?;
        sender
            .try_send(Outgoing::Event {
                plan,
                sent,
                raw_reply_plugin,
            })
            .map_err(|error| {
                let state = match error {
                    mpsc::error::TrySendError::Full(_) => "send queue is full",
                    mpsc::error::TrySendError::Closed(_) => "connection is closed",
                };
                anyhow::anyhow!("OneBot {}: {state}", connection.name)
            })
    }

    fn call(&self, request: &AdapterRequest) -> Result<AdapterResponse> {
        let connection = self.select_connection(request.connection.as_deref())?;
        let payload = protocol::build_rpc_request(connection, request)?;
        let call_timeout = request.timeout.unwrap_or(transport::DEFAULT_TIMEOUT);
        let sender = self.route_sender(&connection.name)?;
        let (reply_tx, reply_rx) = std_mpsc::sync_channel(1);
        sender
            .try_send(Outgoing::Rpc {
                request: payload,
                reply: reply_tx,
                timeout: call_timeout,
            })
            .map_err(|error| {
                let state = match error {
                    mpsc::error::TrySendError::Full(_) => "send queue is full",
                    mpsc::error::TrySendError::Closed(_) => "connection is closed",
                };
                anyhow::anyhow!("OneBot {}: {state}", connection.name)
            })?;
        let packet = reply_rx
            .recv_timeout(call_timeout + std::time::Duration::from_millis(500))
            .map_err(|err| anyhow::anyhow!("OneBot {}: RPC failed ({err})", connection.name))??;
        Ok(protocol::parse_rpc_response(&packet))
    }
}

#[cfg(test)]
#[path = "../tests/unit/lib_tests.rs"]
mod tests;
