use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::SyncSender;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode as AxumStatus};
use axum::routing::post;
use futures_util::stream::FuturesUnordered;
use futures_util::{SinkExt, StreamExt};
use hmac::{Hmac, Mac};
use serde_json::{Value, json};
use sha1::Sha1;
use snb_core::context::BotContext;
use snb_core::event::{Chat, ContentItem, Event, EventType, Message};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, interval, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode, header};
use tokio_tungstenite::tungstenite::{Message as Frame, protocol::WebSocketConfig};
use tokio_tungstenite::{WebSocketStream, accept_hdr_async_with_config, connect_async_with_config};

use crate::config::{Connection, Protocol, Transport};
use crate::protocol::{self, OutgoingPlan};
use crate::{NAME, RouteEntry, Routes};

pub(crate) const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_PENDING: usize = 128;

static NEXT_ROUTE_ID: AtomicU64 = AtomicU64::new(1);

pub(crate) enum Outgoing {
    Event {
        plan: OutgoingPlan,
        sent: Option<Sent>,
        raw_reply_plugin: Option<String>,
    },
    Rpc {
        request: Value,
        reply: SyncSender<Result<Value>>,
        timeout: Duration,
    },
}

#[derive(Clone)]
pub(crate) struct Sent {
    pub(crate) chat: Chat,
    pub(crate) request_id: Option<String>,
    pub(crate) reply_plugin: Option<String>,
    pub(crate) delete_after: Option<Duration>,
}

enum PendingKind {
    MessageSend(Option<Sent>),
    ActionPassthrough { reply_plugin: Option<String> },
    Internal(oneshot::Sender<Value>),
    Rpc(SyncSender<Result<Value>>),
}

struct Pending {
    kind: PendingKind,
    deadline: Instant,
}

struct QueuedFrame {
    request: Value,
    kind: PendingKind,
    timeout: Duration,
}

pub(crate) async fn run(connection: &Connection, bot: Arc<dyn BotContext>, routes: &Routes) {
    match &connection.transport {
        Transport::Forward {
            url,
            reconnect_interval_ms,
        } => loop {
            if let Err(error) = forward(connection, url, bot.clone(), routes).await {
                log::warn!("OneBot {}: {error:#}", connection.name);
            }
            sleep(Duration::from_millis(*reconnect_interval_ms)).await;
        },
        Transport::Reverse { listen, path } => loop {
            if let Err(error) = reverse(connection, *listen, path, bot.clone(), routes).await {
                log::warn!("OneBot {}: {error:#}", connection.name);
            }
            sleep(Duration::from_secs(3)).await;
        },
        Transport::Http {
            api_url,
            webhook_listen,
            webhook_path,
            secret,
        } => loop {
            if let Err(error) = run_http(
                connection,
                api_url,
                *webhook_listen,
                webhook_path,
                secret,
                bot.clone(),
                routes,
            )
            .await
            {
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
    bot: Arc<dyn BotContext>,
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
        DEFAULT_TIMEOUT,
        connect_async_with_config(request, Some(limits()), false),
    )
    .await
    .context("WebSocket connection timed out")??;
    session(connection, socket, bot, routes, None).await
}

async fn reverse(
    connection: &Connection,
    listen: std::net::SocketAddr,
    path: &str,
    bot: Arc<dyn BotContext>,
    routes: &Routes,
) -> Result<()> {
    let listener = TcpListener::bind(listen)
        .await
        .with_context(|| format!("could not bind {listen}"))?;
    log::info!("OneBot {} listening on {listen}{path}", connection.name);

    // Track an active session cancellation handle so a reconnecting client can
    // immediately supersede a half-open or stale socket without blocking accept().
    let mut active_cancel: Option<oneshot::Sender<()>> = None;
    let mut active_task: Option<tokio::task::JoinHandle<()>> = None;

    loop {
        let (stream, _) = listener.accept().await?;
        match timeout(
            DEFAULT_TIMEOUT,
            accept_hdr_async_with_config(
                stream,
                |request: &Request, response| handshake(connection, path, request, response),
                Some(limits()),
            ),
        )
        .await
        {
            Ok(Ok(socket)) => {
                if let Some(cancel) = active_cancel.take() {
                    let _ = cancel.send(());
                }
                if let Some(handle) = active_task.take() {
                    handle.abort();
                }
                let (cancel_tx, cancel_rx) = oneshot::channel();
                let conn_clone = connection.clone();
                let bot_clone = bot.clone();
                let routes_clone = routes.clone();
                active_cancel = Some(cancel_tx);
                active_task = Some(tokio::spawn(async move {
                    if let Err(error) = session(
                        &conn_clone,
                        socket,
                        bot_clone,
                        &routes_clone,
                        Some(cancel_rx),
                    )
                    .await
                    {
                        log::warn!("OneBot {}: {error:#}", conn_clone.name);
                    }
                }));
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

// The route belongs to a specific session ID so a superseded session's Drop
// never removes a newly registered replacement route.
struct RouteGuard {
    routes: Routes,
    name: String,
    id: u64,
}

impl RouteGuard {
    fn register(routes: &Routes, name: &str, tx: mpsc::Sender<Outgoing>) -> Self {
        let id = NEXT_ROUTE_ID.fetch_add(1, Ordering::Relaxed);
        routes
            .lock()
            .unwrap()
            .insert(name.to_owned(), RouteEntry { id, tx });
        Self {
            routes: routes.clone(),
            name: name.to_owned(),
            id,
        }
    }
}

impl Drop for RouteGuard {
    fn drop(&mut self) {
        let mut map = self.routes.lock().unwrap();
        if map.get(&self.name).is_some_and(|entry| entry.id == self.id) {
            map.remove(&self.name);
        }
    }
}

async fn session<S: AsyncRead + AsyncWrite + Unpin>(
    connection: &Connection,
    mut socket: WebSocketStream<S>,
    bot: Arc<dyn BotContext>,
    routes: &Routes,
    mut cancel: Option<oneshot::Receiver<()>>,
) -> Result<()> {
    let (sender, mut receiver) = mpsc::channel(MAX_PENDING);
    let (internal_tx, mut internal_rx) = mpsc::channel::<QueuedFrame>(MAX_PENDING);
    let _route = RouteGuard::register(routes, &connection.name, sender);
    log::info!("OneBot {} connected", connection.name);

    let mut pending = HashMap::<u64, Pending>::new();
    let mut sequence = 0;
    let mut recalls = FuturesUnordered::new();
    let mut expire = interval(Duration::from_secs(1));
    loop {
        let frames: Vec<QueuedFrame> = tokio::select! {
            _ = async {
                match cancel.as_mut() {
                    Some(rx) => { let _ = rx.await; }
                    None => std::future::pending::<()>().await,
                }
            } => {
                log::info!("OneBot {} superseded by a new connection", connection.name);
                break;
            }
            frame = socket.next() => {
                match frame.transpose()? {
                    Some(Frame::Text(text)) => {
                        match serde_json::from_str::<Value>(&text) {
                            Ok(packet) => {
                                if let Some(echo) = packet["echo"].as_str().and_then(|echo| echo.parse().ok()) {
                                    if let Some(entry) = pending.remove(&echo)
                                        && let Some(recall) = handle_response(connection, entry, packet, &bot)
                                        && recalls.len() < MAX_PENDING
                                    {
                                        recalls.push(recall);
                                    }
                                } else if let Some(event) = protocol::receive(connection, packet) {
                                    bot.clone().emit_event_async(event);
                                }
                            }
                            Err(error) => log::debug!("OneBot {} sent invalid JSON: {error}", connection.name),
                        }
                    }
                    Some(Frame::Ping(_)) => timeout(DEFAULT_TIMEOUT, socket.flush()).await??,
                    Some(Frame::Close(_)) => {
                        timeout(DEFAULT_TIMEOUT, socket.flush()).await??;
                        break;
                    }
                    None => break,
                    _ => {}
                }
                continue;
            }
            Some(queued) = internal_rx.recv(), if pending.len() < MAX_PENDING => vec![queued],
            Some(outgoing) = receiver.recv(), if pending.len() < MAX_PENDING => {
                match outgoing {
                    Outgoing::Rpc { request, reply, timeout: call_timeout } => {
                        vec![QueuedFrame {
                            request,
                            kind: PendingKind::Rpc(reply),
                            timeout: call_timeout,
                        }]
                    }
                    Outgoing::Event { plan, sent, raw_reply_plugin } => match plan {
                        OutgoingPlan::Actions(actions) => {
                            let is_passthrough = raw_reply_plugin.is_some();
                            actions
                                .into_iter()
                                .enumerate()
                                .map(|(idx, request)| {
                                    let kind = if is_passthrough {
                                        PendingKind::ActionPassthrough {
                                            reply_plugin: raw_reply_plugin.clone(),
                                        }
                                    } else if idx == 0 {
                                        PendingKind::MessageSend(sent.clone())
                                    } else {
                                        PendingKind::MessageSend(None)
                                    };
                                    QueuedFrame {
                                        request,
                                        kind,
                                        timeout: DEFAULT_TIMEOUT,
                                    }
                                })
                                .collect()
                        }
                        OutgoingPlan::UploadThenSend { uploads, mut message } => {
                            let conn_clone = connection.clone();
                            let itx = internal_tx.clone();
                            tokio::spawn(async move {
                                for upload in &uploads {
                                    let req = protocol::build_v12_upload_action(&conn_clone, &message.chat, upload);
                                    let (tx, rx) = oneshot::channel();
                                    if itx
                                        .send(QueuedFrame {
                                            request: req,
                                            kind: PendingKind::Internal(tx),
                                            timeout: DEFAULT_TIMEOUT,
                                        })
                                        .await
                                        .is_err()
                                    {
                                        return;
                                    }
                                    let Ok(Ok(resp)) = timeout(DEFAULT_TIMEOUT, rx).await else {
                                        log::warn!("OneBot {}: upload_file timed out", conn_clone.name);
                                        return;
                                    };
                                    if resp["retcode"].as_i64() != Some(0) {
                                        log::warn!(
                                            "OneBot {}: upload_file failed (retcode {})",
                                            conn_clone.name,
                                            resp["retcode"]
                                        );
                                        return;
                                    }
                                    let Some(fid) = protocol::id(&resp["data"]["file_id"]) else {
                                        log::warn!("OneBot {}: upload_file missing file_id", conn_clone.name);
                                        return;
                                    };
                                    assign_uploaded_file_id(&mut message, upload, fid);
                                }
                                match protocol::actions(&conn_clone, &EventType::Message, &message) {
                                    Ok(actions) => {
                                        for (idx, request) in actions.into_iter().enumerate() {
                                            let _ = itx
                                                .send(QueuedFrame {
                                                    request,
                                                    kind: PendingKind::MessageSend(if idx == 0 {
                                                        sent.clone()
                                                    } else {
                                                        None
                                                    }),
                                                    timeout: DEFAULT_TIMEOUT,
                                                })
                                                .await;
                                        }
                                    }
                                    Err(err) => log::warn!(
                                        "OneBot {}: failed to send after upload_file: {err:#}",
                                        conn_clone.name
                                    ),
                                }
                            });
                            continue;
                        }
                    }
                }
            }
            Some(recall) = recalls.next(), if pending.len() < MAX_PENDING => {
                match recall {
                    Ok(requests) => requests
                        .into_iter()
                        .map(|request| QueuedFrame {
                            request,
                            kind: PendingKind::MessageSend(None),
                            timeout: DEFAULT_TIMEOUT,
                        })
                        .collect(),
                    Err(error) => {
                        log::warn!("OneBot {} recall failed: {error:#}", connection.name);
                        continue;
                    }
                }
            }
            _ = expire.tick() => {
                let now = Instant::now();
                let mut timed_out = 0usize;
                pending.retain(|_, entry| {
                    if entry.deadline > now {
                        true
                    } else {
                        timed_out += 1;
                        if let PendingKind::Rpc(tx) = &entry.kind {
                            let _ = tx.try_send(Err(anyhow::anyhow!(
                                "OneBot {}: action timed out",
                                connection.name
                            )));
                        }
                        false
                    }
                });
                if timed_out > 0 {
                    log::warn!("OneBot {}: {timed_out} action(s) timed out", connection.name);
                }
                continue;
            }
        };
        for QueuedFrame {
            mut request,
            kind,
            timeout: frame_timeout,
        } in frames
        {
            sequence += 1;
            request["echo"] = json!(sequence.to_string());
            if let Err(err) = timeout(
                DEFAULT_TIMEOUT,
                socket.send(Frame::Text(request.to_string().into())),
            )
            .await
            {
                if let PendingKind::Rpc(tx) = kind {
                    let _ = tx.try_send(Err(anyhow::anyhow!("WebSocket send timed out: {err}")));
                }
                return Err(err.into());
            }
            pending.insert(
                sequence,
                Pending {
                    kind,
                    deadline: Instant::now() + frame_timeout,
                },
            );
        }
    }
    for (_, entry) in pending {
        if let PendingKind::Rpc(tx) = entry.kind {
            let _ = tx.try_send(Err(anyhow::anyhow!(
                "OneBot {}: disconnected before response arrived",
                connection.name
            )));
        }
    }
    log::info!("OneBot {} disconnected", connection.name);
    Ok(())
}

fn assign_uploaded_file_id(
    message: &mut Message,
    upload: &protocol::OutgoingUpload,
    fid: String,
) {
    let idx = match upload {
        protocol::OutgoingUpload::Url { index, .. }
        | protocol::OutgoingUpload::Path { index, .. }
        | protocol::OutgoingUpload::Base64 { index, .. } => *index,
    };
    match &mut message.content[idx] {
        ContentItem::Image { file_id, .. }
        | ContentItem::File { file_id, .. }
        | ContentItem::Audio { file_id, .. }
        | ContentItem::Voice { file_id, .. }
        | ContentItem::Video { file_id, .. } => *file_id = Some(fid),
        _ => {}
    }
}

fn handle_response<'a>(
    connection: &'a Connection,
    entry: Pending,
    packet: Value,
    bot: &Arc<dyn BotContext>,
) -> Option<impl Future<Output = Result<Vec<Value>>> + use<'a>> {
    match entry.kind {
        PendingKind::Internal(tx) => {
            let _ = tx.send(packet);
            None
        }
        PendingKind::Rpc(tx) => {
            let _ = tx.try_send(Ok(packet));
            None
        }
        PendingKind::ActionPassthrough { reply_plugin } => {
            if let Some(target) = reply_plugin {
                let event = Event::typed(
                    EventType::Other(protocol::ACTION_RESPONSE_KIND.into()),
                    NAME,
                    packet.to_string(),
                )
                .with_target_plugin(target);
                bot.clone().emit_event_async(event);
            }
            None
        }
        PendingKind::MessageSend(sent) => {
            if packet["retcode"].as_i64() != Some(0) || packet["status"].as_str() != Some("ok") {
                log::warn!(
                    "OneBot {} action failed (retcode {})",
                    connection.name,
                    packet["retcode"]
                );
                return None;
            }
            let sent = sent?;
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
                bot.clone().emit_event_async(event);
            }
            let delay = sent.delete_after?;
            Some(async move {
                let deadline = Instant::now()
                    .checked_add(delay)
                    .context("recall delay is out of range")?;
                sleep_until(deadline).await;
                protocol::actions(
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
    }
}

// ---------------------------------------------------------------------------
// HTTP API + HTTP Webhook transport (OneBot 11 & OneBot 12)
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct WebhookState {
    connection: Connection,
    secret: String,
    bot: Arc<dyn BotContext>,
}

fn build_http_client(api_url: &str) -> Result<reqwest::Client> {
    let mut builder = reqwest::Client::builder().timeout(DEFAULT_TIMEOUT);
    if let Ok(parsed) = url::Url::parse(api_url)
        && matches!(parsed.host_str(), Some("127.0.0.1" | "localhost" | "::1"))
    {
        builder = builder.no_proxy();
    }
    builder.build().context("failed to build HTTP client")
}

async fn post_onebot_action(
    client: &reqwest::Client,
    connection: &Connection,
    api_url: &str,
    request: &Value,
    call_timeout: Duration,
) -> Result<Value> {
    let (target_url, body) = match connection.version {
        Protocol::V11 => {
            let action = request["action"]
                .as_str()
                .context("OneBot 11 action missing 'action' field")?;
            let base = api_url.trim_end_matches('/');
            (format!("{base}/{action}"), request["params"].clone())
        }
        Protocol::V12 => (api_url.to_owned(), request.clone()),
    };
    let mut req = client.post(&target_url).timeout(call_timeout).json(&body);
    if !connection.access_token.is_empty() {
        req = req.header(
            reqwest::header::AUTHORIZATION,
            format!("Bearer {}", connection.access_token),
        );
    }
    let resp = req
        .send()
        .await
        .with_context(|| format!("HTTP POST {target_url} failed"))?;
    let status = resp.status();
    let packet: Value = resp
        .json()
        .await
        .with_context(|| format!("invalid JSON response from {target_url} (HTTP {status})"))?;
    Ok(packet)
}

pub(crate) fn verify_webhook_auth(
    connection: &Connection,
    secret: &str,
    headers: &HeaderMap,
    body: &[u8],
) -> bool {
    if connection.version == Protocol::V11 && !secret.is_empty() {
        let Some(sig) = headers
            .get("x-signature")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("sha1="))
        else {
            return false;
        };
        let Ok(expected) = hex::decode(sig) else {
            return false;
        };
        let Ok(mut mac) = Hmac::<Sha1>::new_from_slice(secret.as_bytes()) else {
            return false;
        };
        mac.update(body);
        return mac.verify_slice(&expected).is_ok();
    }
    if !connection.access_token.is_empty() {
        return headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v == format!("Bearer {}", connection.access_token));
    }
    true
}

async fn webhook_handler(
    State(state): State<WebhookState>,
    headers: HeaderMap,
    body: Bytes,
) -> AxumStatus {
    if !verify_webhook_auth(&state.connection, &state.secret, &headers, &body) {
        return AxumStatus::UNAUTHORIZED;
    }
    let Ok(packet) = serde_json::from_slice::<Value>(&body) else {
        return AxumStatus::BAD_REQUEST;
    };
    if let Some(event) = protocol::receive(&state.connection, packet) {
        state.bot.clone().emit_event_async(event);
    }
    AxumStatus::NO_CONTENT
}

async fn run_http(
    connection: &Connection,
    api_url: &str,
    webhook_listen: Option<std::net::SocketAddr>,
    webhook_path: &str,
    secret: &str,
    bot: Arc<dyn BotContext>,
    routes: &Routes,
) -> Result<()> {
    let client = build_http_client(api_url)?;
    let (sender, mut receiver) = mpsc::channel::<Outgoing>(MAX_PENDING);
    let _route = RouteGuard::register(routes, &connection.name, sender);
    log::info!("OneBot {} HTTP API ready ({api_url})", connection.name);

    let webhook_task = if let Some(addr) = webhook_listen {
        let listener = TcpListener::bind(addr)
            .await
            .with_context(|| format!("could not bind webhook {addr}"))?;
        log::info!(
            "OneBot {} webhook listening on {addr}{webhook_path}",
            connection.name
        );
        let app = axum::Router::new()
            .route(webhook_path, post(webhook_handler))
            .with_state(WebhookState {
                connection: connection.clone(),
                secret: secret.to_owned(),
                bot: bot.clone(),
            });
        Some(tokio::spawn(async move {
            if let Err(err) = axum::serve(listener, app).await {
                log::warn!("OneBot webhook server exited: {err:#}");
            }
        }))
    } else {
        None
    };

    while let Some(outgoing) = receiver.recv().await {
        let client = client.clone();
        let conn = connection.clone();
        let api_url = api_url.to_owned();
        let bot = bot.clone();
        tokio::spawn(async move {
            match outgoing {
                Outgoing::Rpc {
                    request,
                    reply,
                    timeout: call_timeout,
                } => {
                    let result =
                        post_onebot_action(&client, &conn, &api_url, &request, call_timeout).await;
                    let _ = reply.try_send(result);
                }
                Outgoing::Event {
                    plan,
                    sent,
                    raw_reply_plugin,
                } => {
                    let actions = match plan {
                        OutgoingPlan::Actions(acts) => acts,
                        OutgoingPlan::UploadThenSend {
                            uploads,
                            mut message,
                        } => {
                            for upload in &uploads {
                                let req =
                                    protocol::build_v12_upload_action(&conn, &message.chat, upload);
                                match post_onebot_action(
                                    &client,
                                    &conn,
                                    &api_url,
                                    &req,
                                    DEFAULT_TIMEOUT,
                                )
                                .await
                                {
                                    Ok(resp) if resp["retcode"].as_i64() == Some(0) => {
                                        if let Some(fid) = protocol::id(&resp["data"]["file_id"]) {
                                            assign_uploaded_file_id(&mut message, upload, fid);
                                        } else {
                                            log::warn!(
                                                "OneBot {}: upload_file missing file_id",
                                                conn.name
                                            );
                                            return;
                                        }
                                    }
                                    Ok(resp) => {
                                        log::warn!(
                                            "OneBot {}: upload_file failed (retcode {})",
                                            conn.name,
                                            resp["retcode"]
                                        );
                                        return;
                                    }
                                    Err(err) => {
                                        log::warn!(
                                            "OneBot {}: upload_file HTTP error: {err:#}",
                                            conn.name
                                        );
                                        return;
                                    }
                                }
                            }
                            match protocol::actions(&conn, &EventType::Message, &message) {
                                Ok(acts) => acts,
                                Err(err) => {
                                    log::warn!(
                                        "OneBot {}: failed to build send after upload: {err:#}",
                                        conn.name
                                    );
                                    return;
                                }
                            }
                        }
                    };
                    let is_passthrough = raw_reply_plugin.is_some();
                    for (idx, req) in actions.into_iter().enumerate() {
                        match post_onebot_action(&client, &conn, &api_url, &req, DEFAULT_TIMEOUT)
                            .await
                        {
                            Ok(packet) => {
                                if is_passthrough {
                                    if let Some(target) = raw_reply_plugin.clone() {
                                        let event = Event::typed(
                                            EventType::Other(protocol::ACTION_RESPONSE_KIND.into()),
                                            NAME,
                                            packet.to_string(),
                                        )
                                        .with_target_plugin(target);
                                        bot.clone().emit_event_async(event);
                                    }
                                } else if idx == 0
                                    && let Some(sent_info) = sent.clone()
                                    && packet["retcode"].as_i64() == Some(0)
                                    && let Some(message_id) =
                                        protocol::id(&packet["data"]["message_id"])
                                {
                                    if let Some(reply_plugin) = sent_info.reply_plugin {
                                        let mut event = Event::message_sent(
                                            NAME,
                                            &message_id,
                                            sent_info.request_id,
                                        )
                                        .with_target_plugin(reply_plugin);
                                        if let Some(message) = event.message.as_mut() {
                                            message.chat = sent_info.chat.clone();
                                        }
                                        bot.clone().emit_event_async(event);
                                    }
                                    if let Some(delay) = sent_info.delete_after {
                                        let client = client.clone();
                                        let conn = conn.clone();
                                        let api_url = api_url.clone();
                                        let chat = sent_info.chat;
                                        tokio::spawn(async move {
                                            sleep(delay).await;
                                            if let Ok(reqs) = protocol::actions(
                                                &conn,
                                                &EventType::MessageDelete,
                                                &Message {
                                                    id: Some(message_id),
                                                    chat,
                                                    ..Message::default()
                                                },
                                            ) {
                                                for del_req in reqs {
                                                    let _ = post_onebot_action(
                                                        &client,
                                                        &conn,
                                                        &api_url,
                                                        &del_req,
                                                        DEFAULT_TIMEOUT,
                                                    )
                                                    .await;
                                                }
                                            }
                                        });
                                    }
                                }
                            }
                            Err(err) => {
                                log::warn!("OneBot {} HTTP action failed: {err:#}", conn.name);
                            }
                        }
                    }
                }
            }
        });
    }

    if let Some(handle) = webhook_task {
        handle.abort();
    }
    Ok(())
}
