use std::collections::HashMap;
use std::time::Duration;

use anyhow::{Context, Result};
use futures_util::stream::FuturesUnordered;
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use snb_core::context::BotContext;
use snb_core::event::{Chat, Event, EventType, Message};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::{Instant, interval, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode, header};
use tokio_tungstenite::tungstenite::{Message as Frame, protocol::WebSocketConfig};
use tokio_tungstenite::{WebSocketStream, accept_hdr_async_with_config, connect_async_with_config};

use crate::config::{Connection, Protocol, Transport};
use crate::{NAME, Routes, protocol};

const TIMEOUT: Duration = Duration::from_secs(10);
const MAX_PENDING: usize = 128;

pub(crate) struct Outgoing {
    pub(crate) request: Value,
    pub(crate) sent: Option<Sent>,
}

pub(crate) struct Sent {
    pub(crate) chat: Chat,
    pub(crate) request_id: Option<String>,
    pub(crate) reply_plugin: Option<String>,
    pub(crate) delete_after: Option<Duration>,
}

struct Pending {
    sent: Option<Sent>,
    deadline: Instant,
}

pub(crate) async fn run(connection: &Connection, bot: &dyn BotContext, routes: &Routes) {
    match &connection.transport {
        Transport::Forward {
            url,
            reconnect_interval_ms,
        } => loop {
            if let Err(error) = forward(connection, url, bot, routes).await {
                log::warn!("OneBot {}: {error:#}", connection.name);
            }
            sleep(Duration::from_millis(*reconnect_interval_ms)).await;
        },
        Transport::Reverse { listen, path } => loop {
            if let Err(error) = reverse(connection, *listen, path, bot, routes).await {
                log::warn!("OneBot {}: {error:#}", connection.name);
            }
            sleep(Duration::from_secs(3)).await;
        },
    }
}

fn limits() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(16 * 1024 * 1024))
        .max_frame_size(Some(16 * 1024 * 1024))
}

async fn forward(
    connection: &Connection,
    url: &str,
    bot: &dyn BotContext,
    routes: &Routes,
) -> Result<()> {
    let mut request = url.into_client_request()?;
    if !connection.access_token.is_empty() {
        request.headers_mut().insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", connection.access_token))?,
        );
    }
    let (socket, _) = timeout(
        TIMEOUT,
        connect_async_with_config(request, Some(limits()), false),
    )
    .await
    .context("WebSocket connection timed out")??;
    session(connection, socket, bot, routes).await
}

async fn reverse(
    connection: &Connection,
    listen: std::net::SocketAddr,
    path: &str,
    bot: &dyn BotContext,
    routes: &Routes,
) -> Result<()> {
    let listener = TcpListener::bind(listen)
        .await
        .with_context(|| format!("could not bind {listen}"))?;
    log::info!("OneBot {} listening on {listen}{path}", connection.name);
    loop {
        let (stream, _) = listener.accept().await?;
        match timeout(
            TIMEOUT,
            accept_hdr_async_with_config(
                stream,
                |request: &Request, response| handshake(connection, path, request, response),
                Some(limits()),
            ),
        )
        .await
        {
            Ok(Ok(socket)) => {
                if let Err(error) = session(connection, socket, bot, routes).await {
                    log::warn!("OneBot {}: {error:#}", connection.name);
                }
            }
            Ok(Err(error)) => log::debug!("OneBot {} handshake: {error}", connection.name),
            Err(_) => log::debug!("OneBot {} handshake timed out", connection.name),
        }
    }
}

pub(crate) fn handshake(
    connection: &Connection,
    path: &str,
    request: &Request,
    mut response: Response,
) -> Result<Response, ErrorResponse> {
    let reject = |status| {
        let mut response = ErrorResponse::new(None);
        *response.status_mut() = status;
        response
    };
    if request.uri().path() != path {
        return Err(reject(StatusCode::NOT_FOUND));
    }
    let headers = request.headers();
    if !connection.access_token.is_empty() {
        let authorized = match headers.get(header::AUTHORIZATION) {
            Some(value) => {
                value.as_bytes() == format!("Bearer {}", connection.access_token).as_bytes()
            }
            None => request.uri().query().is_some_and(|query| {
                url::form_urlencoded::parse(query.as_bytes())
                    .any(|(key, value)| key == "access_token" && value == connection.access_token)
            }),
        };
        if !authorized {
            return Err(reject(StatusCode::UNAUTHORIZED));
        }
    }
    match connection.version {
        Protocol::V11 => {
            if headers
                .get("x-client-role")
                .is_some_and(|role| !role.as_bytes().eq_ignore_ascii_case(b"Universal"))
            {
                return Err(reject(StatusCode::BAD_REQUEST));
            }
        }
        Protocol::V12 => {
            if headers.contains_key(header::SEC_WEBSOCKET_PROTOCOL) {
                let protocol = headers
                    .get_all(header::SEC_WEBSOCKET_PROTOCOL)
                    .iter()
                    .filter_map(|value| value.to_str().ok())
                    .flat_map(|value| value.split(',').map(str::trim))
                    .find(|value| {
                        value
                            .strip_prefix("12.")
                            .is_some_and(|implementation| !implementation.is_empty())
                    })
                    .ok_or_else(|| reject(StatusCode::BAD_REQUEST))?;
                response.headers_mut().insert(
                    header::SEC_WEBSOCKET_PROTOCOL,
                    HeaderValue::from_str(protocol).map_err(|_| reject(StatusCode::BAD_REQUEST))?,
                );
            }
        }
    }
    Ok(response)
}

// The route belongs to the socket and is removed even when stop cancels the session.
struct Route<'a> {
    routes: &'a Routes,
    name: &'a str,
}

impl Drop for Route<'_> {
    fn drop(&mut self) {
        self.routes.lock().unwrap().remove(self.name);
    }
}

async fn session<S: AsyncRead + AsyncWrite + Unpin>(
    connection: &Connection,
    mut socket: WebSocketStream<S>,
    bot: &dyn BotContext,
    routes: &Routes,
) -> Result<()> {
    let (sender, mut receiver) = mpsc::channel(MAX_PENDING);
    routes
        .lock()
        .unwrap()
        .insert(connection.name.clone(), sender);
    let _route = Route {
        routes,
        name: &connection.name,
    };
    log::info!("OneBot {} connected", connection.name);

    let mut pending = HashMap::<u64, Pending>::new();
    let mut sequence = 0;
    let mut recalls = FuturesUnordered::new();
    let mut expire = interval(Duration::from_secs(1));
    loop {
        let outgoing = tokio::select! {
            frame = socket.next() => {
                match frame.transpose()? {
                    Some(Frame::Text(text)) => {
                        match serde_json::from_str::<Value>(&text) {
                            Ok(packet) => {
                                if let Some(echo) = packet["echo"].as_str().and_then(|echo| echo.parse().ok()) {
                                    if let Some(entry) = pending.remove(&echo)
                                        && let Some(recall) = handle_response(connection, entry, &packet, bot)
                                    {
                                        if recalls.len() < MAX_PENDING {
                                            recalls.push(recall);
                                        } else {
                                            log::warn!("OneBot {} recall queue is full", connection.name);
                                        }
                                    }
                                } else if let Some(event) = protocol::receive(connection, packet) {
                                    bot.emit_event(event);
                                }
                            }
                            Err(error) => log::debug!("OneBot {} sent invalid JSON: {error}", connection.name),
                        }
                    }
                    Some(Frame::Ping(_)) => timeout(TIMEOUT, socket.flush()).await??,
                    Some(Frame::Close(_)) => {
                        timeout(TIMEOUT, socket.flush()).await??;
                        break;
                    }
                    None => break,
                    _ => {}
                }
                continue;
            }
            Some(outgoing) = receiver.recv(), if pending.len() < MAX_PENDING => outgoing,
            Some(recall) = recalls.next(), if pending.len() < MAX_PENDING => {
                match recall {
                    Ok(request) => Outgoing { request, sent: None },
                    Err(error) => {
                        log::warn!("OneBot {} recall failed: {error:#}", connection.name);
                        continue;
                    }
                }
            }
            _ = expire.tick() => {
                let now = Instant::now();
                let before = pending.len();
                pending.retain(|_, entry| entry.deadline > now);
                if before != pending.len() {
                    log::warn!("OneBot {}: {} action(s) timed out", connection.name, before - pending.len());
                }
                continue;
            }
        };
        let Outgoing { mut request, sent } = outgoing;
        sequence += 1;
        request["echo"] = json!(sequence.to_string());
        timeout(
            TIMEOUT,
            socket.send(Frame::Text(request.to_string().into())),
        )
        .await??;
        pending.insert(
            sequence,
            Pending {
                sent,
                deadline: Instant::now() + TIMEOUT,
            },
        );
    }
    log::info!("OneBot {} disconnected", connection.name);
    Ok(())
}

fn handle_response<'a>(
    connection: &'a Connection,
    entry: Pending,
    packet: &Value,
    bot: &dyn BotContext,
) -> Option<impl Future<Output = Result<Value>> + use<'a>> {
    if packet["retcode"].as_i64() != Some(0) || packet["status"].as_str() != Some("ok") {
        log::warn!(
            "OneBot {} action failed (retcode {})",
            connection.name,
            packet["retcode"]
        );
        return None;
    }
    let sent = entry.sent?;
    let Some(message_id) = protocol::id(&packet["data"]["message_id"]) else {
        log::warn!(
            "OneBot {} send response is missing message_id",
            connection.name
        );
        return None;
    };
    if let Some(reply_plugin) = sent.reply_plugin {
        let mut event = Event::message_sent(NAME, &message_id, sent.request_id)
            .with_target_plugin(reply_plugin);
        if let Some(message) = event.message.as_mut() {
            message.chat = sent.chat.clone();
        }
        bot.emit_event(event);
    }
    let delay = sent.delete_after?;
    Some(async move {
        let deadline = Instant::now()
            .checked_add(delay)
            .context("recall delay is out of range")?;
        sleep_until(deadline).await;
        protocol::action(
            connection,
            &EventType::MessageDelete,
            &Message {
                id: Some(message_id),
                chat: sent.chat,
                ..Message::default()
            },
        )
    })
}
