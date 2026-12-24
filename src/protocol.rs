use std::path::Path;

use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use snb_core::adapter::{AdapterRequest, AdapterResponse};
use snb_core::event::{
    Chat, ChatType, ContentItem, Event, EventType, FileSource, ImageSource, Message, Sender,
};

use crate::NAME;
use crate::config::{Connection, Protocol};

pub(crate) const CONNECTION: &str = "onebot_connection";
pub(crate) const VERSION: &str = "onebot_version";
const PLATFORM: &str = "onebot_platform";
const SELF_ID: &str = "onebot_self_id";
const GUILD_ID: &str = "guild_id";
pub(crate) const ACTION_EVENT_KIND: &str = "onebot.action";
pub(crate) const ACTION_RESPONSE_KIND: &str = "onebot.action_response";

pub(crate) fn id(value: &Value) -> Option<String> {
    match value {
        Value::String(value) if !value.is_empty() => Some(value.clone()),
        Value::Number(value) if value.is_i64() || value.is_u64() => Some(value.to_string()),
        _ => None,
    }
}

fn timestamp_secs(packet: &Value) -> Option<i64> {
    packet["time"]
        .as_i64()
        .or_else(|| packet["time"].as_f64().map(|v| v as i64))
}

fn self_identity(version: Protocol, packet: &Value) -> (Option<String>, Option<String>) {
    match version {
        Protocol::V11 => (None, id(&packet["self_id"])),
        Protocol::V12 => (
            packet["self"]["platform"]
                .as_str()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            id(&packet["self"]["user_id"]),
        ),
    }
}

pub(crate) fn receive(connection: &Connection, packet: Value) -> Option<Event> {
    let (event_type, detail, protocol) = match connection.version {
        Protocol::V11 => (packet["post_type"].as_str()?, &packet["message_type"], "11"),
        Protocol::V12 => (packet["type"].as_str()?, &packet["detail_type"], "12"),
    };
    if matches!(event_type, "meta_event" | "meta") && !connection.emit_meta_events {
        return None;
    }

    let (platform, self_id) = self_identity(connection.version, &packet);
    let ts = timestamp_secs(&packet);

    if event_type != "message" {
        return Some(receive_non_message(
            connection, event_type, &packet, protocol, platform, self_id, ts,
        ));
    }

    let detail = detail.as_str()?;
    let (kind, target) = match detail {
        "private" => (ChatType::Private, "user_id"),
        "group" => (ChatType::Group, "group_id"),
        "channel" if connection.version == Protocol::V12 => (ChatType::Channel, "channel_id"),
        _ => return None,
    };
    let mut chat = Chat::new(id(&packet[target])?);
    chat.kind = Some(kind.clone());
    chat.extra
        .insert(CONNECTION.into(), connection.name.clone());
    chat.extra.insert(VERSION.into(), protocol.to_owned());
    if detail == "channel" {
        chat.extra.insert(GUILD_ID.into(), id(&packet["guild_id"])?);
        if let Some(title) = packet["channel_name"]
            .as_str()
            .or_else(|| packet["qq.channel_name"].as_str())
            .filter(|s| !s.is_empty())
        {
            chat.title = Some(title.to_owned());
        }
    } else if detail == "group"
        && let Some(title) = packet["group_name"].as_str().filter(|s| !s.is_empty())
    {
        chat.title = Some(title.to_owned());
    }
    if let Some(ref p) = platform {
        chat.extra.insert(PLATFORM.into(), p.clone());
    }
    if let Some(ref sid) = self_id {
        chat.extra.insert(SELF_ID.into(), sid.clone());
    }

    let sender = id(&packet["user_id"]).map(|user_id| {
        let mut sender = Sender::new(user_id);
        sender.display_name = ["card", "nickname"]
            .into_iter()
            .filter_map(|key| packet["sender"][key].as_str())
            .find(|name| !name.is_empty())
            .map(str::to_owned);
        if let Some(role) = packet["sender"]["role"].as_str() {
            sender.extra.insert("role".into(), role.to_owned());
        }
        sender
    });
    let is_admin = sender
        .as_ref()
        .is_some_and(|sender| connection.admin_users.contains(&sender.id))
        || (connection.group_admins_are_admins
            && (detail == "group" || detail == "channel")
            && matches!(packet["sender"]["role"].as_str(), Some("owner" | "admin")));

    let mut message = Message {
        id: id(&packet["message_id"]),
        sender,
        chat,
        is_admin,
        self_id: self_id.clone(),
        timestamp: ts,
        ..Message::default()
    };
    match &packet["message"] {
        Value::Array(segments) => {
            for segment in segments {
                read_segment(connection.version, segment, &mut message);
            }
        }
        Value::String(text) if connection.version == Protocol::V11 => {
            for segment in crate::cq::parse(text) {
                read_segment(connection.version, &segment, &mut message);
            }
        }
        _ => return None,
    }

    let allow_command = if kind == ChatType::Group && connection.require_mention_in_group {
        message.is_mentioning_self()
    } else {
        true
    };
    let command = allow_command
        .then(|| parse_leading_command(&message.content, &connection.command_prefixes))
        .flatten();

    let mut event = match command {
        Some((name, args)) => Event::command(NAME, name, args),
        None => Event::message(NAME, ""),
    };
    event.sub_type = packet["sub_type"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| Some(detail.to_owned()));
    event.extra.insert(CONNECTION.into(), connection.name.clone());
    event.extra.insert(VERSION.into(), protocol.to_owned());
    if let Some(p) = platform {
        event.extra.insert(PLATFORM.into(), p);
    }
    if let Some(sid) = self_id {
        event.extra.insert(SELF_ID.into(), sid);
    }
    event.message = Some(message);
    Some(event.with_reply_plugin(NAME))
}

fn parse_leading_command(content: &[ContentItem], prefixes: &[String]) -> Option<(String, String)> {
    // Skip leading inline mentions (e.g. `@bot /ping`) and collect contiguous leading text.
    let mut leading_text = String::new();
    let mut seen_text = false;
    for item in content {
        match item {
            ContentItem::Mention { .. } if !seen_text => continue,
            ContentItem::Text { text, .. } => {
                seen_text = true;
                leading_text.push_str(text);
            }
            _ => break,
        }
    }
    let trimmed = leading_text.trim_start();
    for prefix in prefixes {
        if prefix.is_empty() {
            continue;
        }
        if let Some(rest) = trimmed.strip_prefix(prefix.as_str()) {
            let mut parts = rest.splitn(2, char::is_whitespace);
            let name = parts.next().filter(|n| !n.is_empty())?;
            let args = parts.next().unwrap_or("").trim_start();
            return Some((name.to_owned(), args.to_owned()));
        }
    }
    None
}

fn receive_non_message(
    connection: &Connection,
    event_type: &str,
    packet: &Value,
    protocol: &str,
    platform: Option<String>,
    self_id: Option<String>,
    timestamp: Option<i64>,
) -> Event {
    let detail = packet["detail_type"]
        .as_str()
        .or_else(|| packet[format!("{event_type}_type")].as_str())
        .filter(|s| !s.is_empty());
    let sub_type = match (detail, packet["sub_type"].as_str().filter(|s| !s.is_empty())) {
        (Some(d), Some(s)) if d != s => format!("{d}.{s}"),
        (Some(d), _) => d.to_owned(),
        (None, Some(s)) => s.to_owned(),
        (None, None) => event_type.to_owned(),
    };
    let raw_json = packet.to_string();
    let mut event = match event_type {
        "notice" => Event::notice(NAME, sub_type, raw_json),
        "request" => Event::request(NAME, sub_type, raw_json),
        "meta_event" | "meta" => Event::meta(NAME, sub_type, raw_json),
        "message_sent" => Event::notice(NAME, "message_sent", raw_json),
        other => Event::typed(
            EventType::Other(format!("onebot.{protocol}.{other}")),
            NAME,
            raw_json,
        )
        .with_sub_type(sub_type),
    };
    event.extra.insert(CONNECTION.into(), connection.name.clone());
    event.extra.insert(VERSION.into(), protocol.to_owned());
    if let Some(ref p) = platform {
        event.extra.insert(PLATFORM.into(), p.clone());
    }
    if let Some(ref sid) = self_id {
        event.extra.insert(SELF_ID.into(), sid.clone());
    }
    for key in [
        "flag",
        "request_type",
        "notice_type",
        "operator_id",
        "comment",
        "guild_id",
        "channel_id",
    ] {
        if let Some(val) = id(&packet[key]) {
            event.extra.insert(key.into(), val);
        }
    }
    event.message =
        build_non_message_context(connection, packet, protocol, platform, self_id, timestamp);
    event.with_reply_plugin(NAME)
}

fn build_non_message_context(
    connection: &Connection,
    packet: &Value,
    protocol: &str,
    platform: Option<String>,
    self_id: Option<String>,
    timestamp: Option<i64>,
) -> Option<Message> {
    let (chat_id, kind) = if let Some(gid) = id(&packet["group_id"]) {
        (gid, ChatType::Group)
    } else if let Some(cid) = id(&packet["channel_id"]) {
        (cid, ChatType::Channel)
    } else {
        let uid = id(&packet["user_id"])?;
        (uid, ChatType::Private)
    };
    let mut chat = Chat::new(chat_id);
    chat.kind = Some(kind);
    chat.extra
        .insert(CONNECTION.into(), connection.name.clone());
    chat.extra.insert(VERSION.into(), protocol.to_owned());
    if let Some(gid) = id(&packet["guild_id"]) {
        chat.extra.insert(GUILD_ID.into(), gid);
    }
    if let Some(p) = platform {
        chat.extra.insert(PLATFORM.into(), p);
    }
    if let Some(ref sid) = self_id {
        chat.extra.insert(SELF_ID.into(), sid.clone());
    }
    let sender = id(&packet["user_id"]).map(Sender::new);
    Some(Message {
        id: id(&packet["message_id"]),
        sender,
        chat,
        self_id,
        timestamp,
        ..Message::default()
    })
}

fn read_segment(version: Protocol, segment: &Value, message: &mut Message) {
    let Some(kind) = segment["type"].as_str() else {
        return;
    };
    let data = &segment["data"];
    let file_key = if version == Protocol::V11 {
        "file"
    } else {
        "file_id"
    };
    let item = match (version, kind) {
        (_, "text") => data["text"].as_str().map(ContentItem::text),
        (Protocol::V11, "reply") => {
            message.reply_to = id(&data["id"]).or(message.reply_to.take());
            None
        }
        (Protocol::V12, "reply") => {
            message.reply_to = id(&data["message_id"]).or(message.reply_to.take());
            None
        }
        (Protocol::V11, "at") => {
            if let Some(qq) = id(&data["qq"]) {
                message.at.push(qq.clone());
                let name = data["name"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
                if qq == "all" {
                    Some(ContentItem::Mention {
                        user_id: None,
                        name,
                    })
                } else {
                    Some(ContentItem::Mention {
                        user_id: Some(qq),
                        name,
                    })
                }
            } else {
                None
            }
        }
        (Protocol::V12, "mention") => {
            if let Some(uid) = id(&data["user_id"]) {
                message.at.push(uid.clone());
                Some(ContentItem::Mention {
                    user_id: Some(uid),
                    name: data["user_name"]
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .map(str::to_owned),
                })
            } else {
                None
            }
        }
        (Protocol::V12, "mention_all") => {
            message.at.push("all".into());
            Some(ContentItem::mention_all())
        }
        (_, "image") => {
            let file_id = id(&data[file_key]);
            id(&data["url"])
                .map(ImageSource::Url)
                .or_else(|| file_id.clone().map(ImageSource::Id))
                .map(|source| ContentItem::Image {
                    source,
                    file_id,
                    caption: None,
                })
        }
        (Protocol::V11, "record") | (Protocol::V12, "voice") => {
            let file_id = id(&data[file_key]);
            id(&data["url"])
                .map(FileSource::Url)
                .or_else(|| file_id.clone().map(FileSource::Id))
                .map(|source| ContentItem::Voice {
                    source,
                    file_id,
                    duration: data["duration"].as_u64().and_then(|d| u32::try_from(d).ok()),
                })
        }
        (Protocol::V12, "audio") => {
            let file_id = id(&data[file_key]);
            id(&data["url"])
                .map(FileSource::Url)
                .or_else(|| file_id.clone().map(FileSource::Id))
                .map(|source| ContentItem::Audio {
                    source,
                    file_name: id(&data["name"]),
                    file_id,
                    duration: data["duration"].as_u64().and_then(|d| u32::try_from(d).ok()),
                })
        }
        (_, "video") => {
            let file_id = id(&data[file_key]);
            id(&data["url"])
                .map(FileSource::Url)
                .or_else(|| file_id.clone().map(FileSource::Id))
                .map(|source| ContentItem::Video {
                    source,
                    file_name: id(&data["name"]),
                    file_id,
                    caption: None,
                    duration: data["duration"].as_u64().and_then(|d| u32::try_from(d).ok()),
                })
        }
        (_, "location") => {
            let lat = data["latitude"]
                .as_f64()
                .or_else(|| data["lat"].as_f64())
                .or_else(|| data["lat"].as_str().and_then(|s| s.parse().ok()));
            let lon = data["longitude"]
                .as_f64()
                .or_else(|| data["lon"].as_f64())
                .or_else(|| data["lon"].as_str().and_then(|s| s.parse().ok()));
            lat.zip(lon).map(|(latitude, longitude)| ContentItem::Location {
                latitude,
                longitude,
                title: data["title"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                content: data["content"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
            })
        }
        (_, "file") => {
            let file_id = id(&data[file_key]);
            id(&data["url"])
                .map(FileSource::Url)
                .or_else(|| file_id.clone().map(FileSource::Id))
                .map(|source| ContentItem::File {
                    source,
                    file_name: id(&data["name"]),
                    file_id,
                })
        }
        _ => Some(ContentItem::Other {
            kind: kind.to_owned(),
            data: data.to_string(),
        }),
    };
    message.content.extend(item);
}

fn wire_id(protocol: Protocol, value: &str) -> Result<Value> {
    ensure!(!value.is_empty(), "OneBot identifier is empty");
    match protocol {
        Protocol::V11 => Ok(json!(
            value
                .parse::<i64>()
                .context("OneBot 11 requires a numeric identifier")?
        )),
        Protocol::V12 => Ok(json!(value)),
    }
}

fn segment(kind: &str, data: Value) -> Value {
    json!({"type": kind, "data": data})
}

pub(crate) enum OutgoingUpload {
    Url { index: usize, name: String, url: String },
    Path { index: usize, name: String, path: String },
    Base64 { index: usize, name: String, data: String },
}

pub(crate) enum OutgoingPlan {
    Actions(Vec<Value>),
    UploadThenSend {
        uploads: Vec<OutgoingUpload>,
        message: Box<Message>,
    },
}

pub(crate) fn build_rpc_request(
    connection: &Connection,
    request: &AdapterRequest,
) -> Result<Value> {
    ensure!(!request.action.trim().is_empty(), "action name is empty");
    let params: Value = if request.params.trim().is_empty() {
        json!({})
    } else {
        serde_json::from_str(&request.params).context("AdapterRequest.params must be valid JSON")?
    };
    ensure!(
        params.is_object(),
        "AdapterRequest.params must be a JSON object"
    );
    let mut payload = json!({
        "action": request.action,
        "params": params,
    });
    if connection.version == Protocol::V12 {
        attach_v12_self(connection, None, &mut payload);
    }
    Ok(payload)
}

pub(crate) fn parse_rpc_response(packet: &Value) -> AdapterResponse {
    let code = packet["retcode"].as_i64().unwrap_or(-1);
    let ok = code == 0 && packet["status"].as_str().is_none_or(|s| s == "ok");
    let message = packet["message"]
        .as_str()
        .or_else(|| packet["wording"].as_str())
        .or_else(|| packet["msg"].as_str())
        .unwrap_or("")
        .to_owned();
    let data = packet
        .get("data")
        .map(ToString::to_string)
        .unwrap_or_else(|| "null".to_owned());
    AdapterResponse {
        ok,
        code,
        message,
        data,
    }
}

pub(crate) fn plan_outgoing(connection: &Connection, event: &Event) -> Result<OutgoingPlan> {
    if let EventType::Other(kind) = &event.event_type
        && kind == ACTION_EVENT_KIND
    {
        let mut req: Value = serde_json::from_str(&event.data)
            .context("onebot.action requires JSON payload in Event::data")?;
        ensure!(
            req["action"].as_str().is_some_and(|a| !a.is_empty()),
            "onebot.action JSON requires non-empty 'action' field"
        );
        if req.get("params").is_none() {
            req["params"] = json!({});
        }
        if connection.version == Protocol::V12 && req.get("self").is_none() {
            attach_v12_self(connection, event.message.as_ref().map(|m| &m.chat), &mut req);
        }
        return Ok(OutgoingPlan::Actions(vec![req]));
    }

    let message = event
        .message
        .as_ref()
        .context("outgoing OneBot event requires a message")?;

    if connection.version == Protocol::V12 && event.event_type == EventType::Message {
        let uploads = collect_v12_uploads(message);
        if !uploads.is_empty() {
            return Ok(OutgoingPlan::UploadThenSend {
                uploads,
                message: Box::new(message.clone()),
            });
        }
    }

    Ok(OutgoingPlan::Actions(actions(
        connection,
        &event.event_type,
        message,
    )?))
}

fn push_file_upload(
    uploads: &mut Vec<OutgoingUpload>,
    index: usize,
    source: &FileSource,
    file_name: Option<&String>,
    fallback: &str,
) {
    match source {
        FileSource::Url(url) => uploads.push(OutgoingUpload::Url {
            index,
            name: file_name
                .cloned()
                .unwrap_or_else(|| filename_from_url(url, fallback)),
            url: url.clone(),
        }),
        FileSource::Path(path) => uploads.push(OutgoingUpload::Path {
            index,
            name: file_name
                .cloned()
                .unwrap_or_else(|| filename_from_path(path, fallback)),
            path: path.clone(),
        }),
        FileSource::Base64(data) => uploads.push(OutgoingUpload::Base64 {
            index,
            name: file_name.cloned().unwrap_or_else(|| fallback.to_owned()),
            data: data.clone(),
        }),
        FileSource::Id(_) | _ => {}
    }
}

fn collect_v12_uploads(message: &Message) -> Vec<OutgoingUpload> {
    let mut uploads = Vec::new();
    for (index, item) in message.content.iter().enumerate() {
        match item {
            ContentItem::Image {
                source,
                file_id: None,
                ..
            } => match source {
                ImageSource::Url(url) => uploads.push(OutgoingUpload::Url {
                    index,
                    name: filename_from_url(url, "image.png"),
                    url: url.clone(),
                }),
                ImageSource::Path(path) => uploads.push(OutgoingUpload::Path {
                    index,
                    name: filename_from_path(path, "image.png"),
                    path: path.clone(),
                }),
                ImageSource::Base64(data) => uploads.push(OutgoingUpload::Base64 {
                    index,
                    name: "image.png".into(),
                    data: data.clone(),
                }),
                ImageSource::Id(_) | _ => {}
            },
            ContentItem::File {
                source,
                file_name,
                file_id: None,
            } => push_file_upload(&mut uploads, index, source, file_name.as_ref(), "file.bin"),
            ContentItem::Audio {
                source,
                file_name,
                file_id: None,
                ..
            } => push_file_upload(
                &mut uploads,
                index,
                source,
                file_name.as_ref(),
                "audio.mp3",
            ),
            ContentItem::Voice {
                source,
                file_id: None,
                ..
            } => push_file_upload(&mut uploads, index, source, None, "voice.amr"),
            ContentItem::Video {
                source,
                file_name,
                file_id: None,
                ..
            } => push_file_upload(
                &mut uploads,
                index,
                source,
                file_name.as_ref(),
                "video.mp4",
            ),
            _ => {}
        }
    }
    uploads
}

pub(crate) fn build_v12_upload_action(
    connection: &Connection,
    chat: &Chat,
    upload: &OutgoingUpload,
) -> Value {
    let params = match upload {
        OutgoingUpload::Url { name, url, .. } => json!({"type": "url", "name": name, "url": url}),
        OutgoingUpload::Path { name, path, .. } => {
            json!({"type": "path", "name": name, "path": path})
        }
        OutgoingUpload::Base64 { name, data, .. } => {
            json!({"type": "data", "name": name, "data": data})
        }
    };
    let mut request = json!({"action": "upload_file", "params": params});
    attach_v12_self(connection, Some(chat), &mut request);
    request
}

type OutgoingSegments = (Vec<Value>, Vec<(String, String)>);

fn ob11_file_uri(source: &FileSource, fallback: &str) -> Result<(String, String)> {
    match source {
        FileSource::Url(url) => Ok((url.clone(), filename_from_url(url, fallback))),
        FileSource::Path(path) => Ok((
            url::Url::from_file_path(path)
                .map_err(|()| anyhow::anyhow!("OneBot 11 file path must be absolute"))?
                .to_string(),
            filename_from_path(path, fallback),
        )),
        FileSource::Id(id) => Ok((id.clone(), fallback.to_owned())),
        FileSource::Base64(data) => Ok((format!("base64://{data}"), fallback.to_owned())),
        other => bail!("unsupported OneBot 11 file source: {other:?}"),
    }
}

fn v12_file_id<'a>(source: &'a FileSource, file_id: Option<&'a str>, label: &str) -> Result<&'a str> {
    file_id
        .or(match source {
            FileSource::Id(id) => Some(id.as_str()),
            _ => None,
        })
        .with_context(|| format!("OneBot 12 {label} requires a file_id"))
}

fn mention_segment(version: Protocol, user_id: Option<&str>) -> Result<Value> {
    Ok(match (version, user_id) {
        (Protocol::V11, None) | (Protocol::V11, Some("all")) => segment("at", json!({"qq": "all"})),
        (Protocol::V11, Some(user)) => segment("at", json!({"qq": wire_id(version, user)?})),
        (Protocol::V12, None) | (Protocol::V12, Some("all")) => segment("mention_all", json!({})),
        (Protocol::V12, Some(user)) => {
            segment("mention", json!({"user_id": wire_id(version, user)?}))
        }
    })
}

fn outgoing_segments(version: Protocol, message: &Message) -> Result<OutgoingSegments> {
    let mut segments = Vec::new();
    let mut ob11_files = Vec::new();
    if let Some(reply) = &message.reply_to {
        let reply = wire_id(version, reply)?;
        segments.push(segment(
            "reply",
            match version {
                Protocol::V11 => json!({"id": reply}),
                Protocol::V12 => json!({"message_id": reply}),
            },
        ));
    }
    // Preserve exact inline ordering when `ContentItem::Mention` items exist;
    // otherwise fall back to prepending legacy `message.at`.
    let has_inline_mentions = message
        .content
        .iter()
        .any(|item| matches!(item, ContentItem::Mention { .. }));
    if !has_inline_mentions {
        for mention in &message.at {
            segments.push(mention_segment(version, Some(mention.as_str()))?);
        }
    }
    for item in &message.content {
        match item {
            ContentItem::Text { text, .. } => {
                segments.push(segment("text", json!({"text": text})));
            }
            ContentItem::Mention { user_id, .. } => {
                segments.push(mention_segment(version, user_id.as_deref())?);
            }
            ContentItem::Image {
                source,
                file_id,
                caption,
            } => {
                let output = match version {
                    Protocol::V11 => {
                        let file = match source {
                            ImageSource::Url(url) | ImageSource::Id(url) => url.clone(),
                            ImageSource::Path(path) => url::Url::from_file_path(path)
                                .map_err(|()| {
                                    anyhow::anyhow!("OneBot 11 image path must be absolute")
                                })?
                                .to_string(),
                            ImageSource::Base64(data) => format!("base64://{data}"),
                            other => bail!("unsupported OneBot 11 image source: {other:?}"),
                        };
                        segment("image", json!({"file": file}))
                    }
                    Protocol::V12 => segment(
                        "image",
                        json!({"file_id": file_id_for_image(source, file_id.as_deref())?}),
                    ),
                };
                segments.push(output);
                if let Some(caption) = caption {
                    segments.push(segment("text", json!({"text": caption})));
                }
            }
            ContentItem::Voice {
                source, file_id, ..
            } => match version {
                Protocol::V11 => {
                    let (file, _) = ob11_file_uri(source, "voice.amr")?;
                    segments.push(segment("record", json!({"file": file})));
                }
                Protocol::V12 => {
                    let fid = v12_file_id(source, file_id.as_deref(), "voice")?;
                    segments.push(segment("voice", json!({"file_id": fid})));
                }
            },
            ContentItem::Audio {
                source, file_id, ..
            } => match version {
                Protocol::V11 => {
                    let (file, _) = ob11_file_uri(source, "audio.mp3")?;
                    segments.push(segment("record", json!({"file": file})));
                }
                Protocol::V12 => {
                    let fid = v12_file_id(source, file_id.as_deref(), "audio")?;
                    segments.push(segment("audio", json!({"file_id": fid})));
                }
            },
            ContentItem::Video {
                source,
                file_id,
                caption,
                ..
            } => {
                match version {
                    Protocol::V11 => {
                        let (file, _) = ob11_file_uri(source, "video.mp4")?;
                        segments.push(segment("video", json!({"file": file})));
                    }
                    Protocol::V12 => {
                        let fid = v12_file_id(source, file_id.as_deref(), "video")?;
                        segments.push(segment("video", json!({"file_id": fid})));
                    }
                }
                if let Some(caption) = caption {
                    segments.push(segment("text", json!({"text": caption})));
                }
            }
            ContentItem::Location {
                latitude,
                longitude,
                title,
                content,
            } => match version {
                Protocol::V11 => segments.push(segment(
                    "location",
                    json!({
                        "lat": latitude,
                        "lon": longitude,
                        "title": title.as_deref().unwrap_or(""),
                        "content": content.as_deref().unwrap_or(""),
                    }),
                )),
                Protocol::V12 => segments.push(segment(
                    "location",
                    json!({
                        "latitude": latitude,
                        "longitude": longitude,
                        "title": title.as_deref().unwrap_or(""),
                        "content": content.as_deref().unwrap_or(""),
                    }),
                )),
            },
            ContentItem::File {
                source,
                file_name,
                file_id,
            } => match version {
                Protocol::V12 => {
                    let fid = v12_file_id(source, file_id.as_deref(), "file")?;
                    segments.push(segment("file", json!({"file_id": fid})));
                }
                Protocol::V11 => {
                    let (file_ref, fallback_name) = ob11_file_uri(source, "file.bin")?;
                    ob11_files.push((file_ref, file_name.clone().unwrap_or(fallback_name)));
                }
            },
            ContentItem::Other { kind, data } => {
                let data: Value =
                    serde_json::from_str(data).context("invalid custom message segment")?;
                ensure!(
                    data.is_object(),
                    "custom message segment data must be an object"
                );
                segments.push(segment(kind, data));
            }
            other => {
                log::debug!("OneBot ignored unsupported outgoing content item: {other:?}");
            }
        }
    }
    Ok((segments, ob11_files))
}

fn file_id_for_image<'a>(source: &'a ImageSource, file_id: Option<&'a str>) -> Result<&'a str> {
    file_id
        .or(match source {
            ImageSource::Id(id) => Some(id.as_str()),
            _ => None,
        })
        .context("OneBot 12 image requires a file_id")
}

pub(crate) fn actions(
    connection: &Connection,
    event_type: &EventType,
    message: &Message,
) -> Result<Vec<Value>> {
    let version = connection.version;
    match event_type {
        EventType::MessageDelete => {
            let message_id = message
                .id
                .as_deref()
                .context("message ID is required for recall")?;
            let action = if version == Protocol::V11 {
                "delete_msg"
            } else {
                "delete_message"
            };
            let mut request = json!({
                "action": action,
                "params": {"message_id": wire_id(version, message_id)?}
            });
            if version == Protocol::V12 {
                attach_v12_self(connection, Some(&message.chat), &mut request);
            }
            Ok(vec![request])
        }
        EventType::Message => {
            let (message_value, ob11_files) = outgoing_segments(version, message)?;
            let chat_id = wire_id(version, &message.chat.id)?;
            let mut out = Vec::new();
            if !message_value.is_empty() {
                let (action_name, detail, mut params) = match &message.chat.kind {
                    Some(ChatType::Private) => {
                        ("send_private_msg", "private", json!({"user_id": chat_id}))
                    }
                    Some(ChatType::Group) => {
                        ("send_group_msg", "group", json!({"group_id": chat_id}))
                    }
                    Some(ChatType::Channel) if version == Protocol::V12 => {
                        let guild_id = message
                            .chat
                            .extra
                            .get(GUILD_ID)
                            .context("channel requires guild_id")?;
                        (
                            "send_message",
                            "channel",
                            json!({"guild_id": guild_id, "channel_id": chat_id}),
                        )
                    }
                    _ => bail!("OneBot requires a supported chat type"),
                };
                params["message"] = json!(message_value);
                let mut request = if version == Protocol::V12 {
                    params["detail_type"] = json!(detail);
                    json!({"action": "send_message", "params": params})
                } else {
                    json!({"action": action_name, "params": params})
                };
                if version == Protocol::V12 {
                    attach_v12_self(connection, Some(&message.chat), &mut request);
                }
                out.push(request);
            }
            for (file_ref, file_name) in ob11_files {
                let request = match &message.chat.kind {
                    Some(ChatType::Group) => json!({
                        "action": "upload_group_file",
                        "params": {"group_id": chat_id, "file": file_ref, "name": file_name}
                    }),
                    Some(ChatType::Private) => json!({
                        "action": "upload_private_file",
                        "params": {"user_id": chat_id, "file": file_ref, "name": file_name}
                    }),
                    _ => bail!("OneBot 11 file upload requires private or group chat"),
                };
                out.push(request);
            }
            ensure!(!out.is_empty(), "no OneBot message segments to send");
            Ok(out)
        }
        _ => bail!("unsupported OneBot outgoing event type"),
    }
}

#[cfg(test)]
pub(crate) fn action(
    connection: &Connection,
    event_type: &EventType,
    message: &Message,
) -> Result<Value> {
    actions(connection, event_type, message)?
        .into_iter()
        .next()
        .context("no OneBot action produced")
}

fn attach_v12_self(connection: &Connection, chat: Option<&Chat>, request: &mut Value) {
    let identity = chat
        .and_then(|c| c.extra.get(PLATFORM).zip(c.extra.get(SELF_ID)))
        .or_else(|| {
            connection
                .platform
                .as_ref()
                .zip(connection.self_id.as_ref())
        });
    if let Some((platform, user_id)) = identity {
        request["self"] = json!({"platform": platform, "user_id": user_id});
    }
}

fn filename_from_path(path: &str, fallback: &str) -> String {
    Path::new(path)
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|s| !s.is_empty())
        .unwrap_or(fallback)
        .to_owned()
}

fn filename_from_url(raw: &str, fallback: &str) -> String {
    url::Url::parse(raw)
        .ok()
        .and_then(|u| u.path_segments()?.next_back().map(str::to_owned))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| fallback.to_owned())
}
