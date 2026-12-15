mod config;
mod cq;
mod protocol;
mod transport;

use std::collections::HashMap;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use snb_core::adapter::{Adapter, run_async};
use snb_core::context::{self, BotContext};
use snb_core::event::{Event, EventType};
use snb_core::plugin::{PluginType, SnbPlugin, Version};
use snb_macros::plugin;
use tokio::sync::{mpsc, watch};

use config::Config;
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
            minor: 1,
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
                    routes: Mutex::new(HashMap::new()),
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

type Routes = Mutex<HashMap<String, mpsc::Sender<Outgoing>>>;

struct OneBotAdapter {
    config: Config,
    routes: Routes,
    stop: watch::Sender<bool>,
}

impl Adapter for OneBotAdapter {
    fn run(&self, bot: Arc<dyn BotContext>) {
        run_async(async {
            let mut stop = self.stop.subscribe();
            let connections = self
                .config
                .connections
                .iter()
                .map(|connection| transport::run(connection, bot.as_ref(), &self.routes));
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
        let message = event
            .message
            .as_ref()
            .context("outgoing OneBot event requires a message")?;
        let connection = match message.chat.extra.get(protocol::CONNECTION) {
            Some(name) => self
                .config
                .connections
                .iter()
                .find(|connection| connection.name == *name)
                .with_context(|| format!("unknown OneBot connection: {name}"))?,
            None => match self.config.connections.as_slice() {
                [connection] => connection,
                _ => anyhow::bail!(
                    "set Chat::extra[onebot_connection] to select a OneBot connection"
                ),
            },
        };
        let request = protocol::action(connection, &event.event_type, message)?;
        let sent = (event.event_type == EventType::Message).then(|| transport::Sent {
            chat: message.chat.clone(),
            request_id: message.id.clone(),
            reply_plugin: event.reply_plugin.clone(),
            delete_after: message.delete_after,
        });
        let sender = self
            .routes
            .lock()
            .unwrap()
            .get(&connection.name)
            .cloned()
            .with_context(|| format!("OneBot connection {} is offline", connection.name))?;
        sender
            .try_send(Outgoing { request, sent })
            .map_err(|error| {
                let state = match error {
                    mpsc::error::TrySendError::Full(_) => "send queue is full",
                    mpsc::error::TrySendError::Closed(_) => "connection is closed",
                };
                anyhow::anyhow!("OneBot {}: {state}", connection.name)
            })
    }
}

#[cfg(test)]
#[path = "../tests/unit/lib_tests.rs"]
mod tests;
