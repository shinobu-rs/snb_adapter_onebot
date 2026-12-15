use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use snb_core::event::{
    Chat, ChatType, ContentItem, Event, EventType, FileSource, ImageSource, Message, Sender,
};

use crate::NAME;
use crate::config::{Connection, Protocol};

pub(crate) const CONNECTION: &str = "onebot_connection";
const PLATFORM: &str = "onebot_platform";
const SELF_ID: &str = "onebot_self_id";
const GUILD_ID: &str = "guild_id";

pub(crate) fn id(value: &Value) -> Option<String> {
    match value {
        Value::String(value) if !value.is_empty() => Some(value.clone()),
        Value::Number(value) if value.is_i64() || value.is_u64() => Some(value.to_string()),
        _ => None,
    }
}

pub(crate) fn receive(connection: &Connection, packet: Value) -> Option<Event> {
    let (event_type, detail, protocol) = match connection.version {
        Protocol::V11 => (packet["post_type"].as_str()?, &packet["message_type"], "11"),
        Protocol::V12 => (packet["type"].as_str()?, &packet["detail_type"], "12"),
    };
    if event_type != "message" {
        let detail = packet["detail_type"]
            .as_str()
            .or_else(|| packet[format!("{event_type}_type")].as_str());
        let kind = match detail {
            Some(detail) if !detail.is_empty() => {
                format!("onebot.{protocol}.{event_type}.{detail}")
            }
            _ => format!("onebot.{protocol}.{event_type}"),
        };
        let mut event = Event::message(NAME, "");
        event.event_type = EventType::Other(kind);
        event.message = None;
        event.data = packet.to_string();
        return Some(event.with_reply_plugin(NAME));
    }

    let detail = detail.as_str()?;
    let (kind, target) = match detail {
        "private" => (ChatType::Private, "user_id"),
        "group" => (ChatType::Group, "group_id"),
        "channel" if connection.version == Protocol::V12 => (ChatType::Channel, "channel_id"),
        _ => return None,
    };
    let mut chat = Chat::new(id(&packet[target])?);
    chat.kind = Some(kind);
    chat.extra
        .insert(CONNECTION.into(), connection.name.clone());
    if detail == "channel" {
        chat.extra.insert(GUILD_ID.into(), id(&packet["guild_id"])?);
    }
    if let (Some(platform), Some(self_id)) = (
        packet["self"]["platform"].as_str(),
        id(&packet["self"]["user_id"]),
    ) {
        chat.extra.insert(PLATFORM.into(), platform.to_owned());
        chat.extra.insert(SELF_ID.into(), self_id);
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
        || (connection.version == Protocol::V11
            && connection.group_admins_are_admins
            && detail == "group"
            && matches!(packet["sender"]["role"].as_str(), Some("owner" | "admin")));

    let mut message = Message {
        id: id(&packet["message_id"]),
        sender,
        chat,
        is_admin,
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

    let leading_text: String = message
        .content
        .iter()
        .map_while(|segment| match segment {
            ContentItem::Text { text, .. } => Some(text.as_str()),
            _ => None,
        })
        .collect();
    let command = leading_text.strip_prefix('/').and_then(|rest| {
        let mut parts = rest.splitn(2, char::is_whitespace);
        let name = parts.next().filter(|name| !name.is_empty())?;
        Some((name, parts.next().unwrap_or("").trim_start()))
    });
    let mut event = match command {
        Some((name, args)) => Event::command(NAME, name, args),
        None => Event::message(NAME, ""),
    };
    event.message = Some(message);
    Some(event.with_reply_plugin(NAME))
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
            message.at.extend(id(&data["qq"]));
            None
        }
        (Protocol::V12, "mention") => {
            message.at.extend(id(&data["user_id"]));
            None
        }
        (Protocol::V12, "mention_all") => {
            message.at.push("all".into());
            None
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

fn outgoing_segments(version: Protocol, message: &Message) -> Result<Vec<Value>> {
    let mut segments = Vec::new();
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
    for mention in &message.at {
        segments.push(match (version, mention.as_str()) {
            (Protocol::V11, "all") => segment("at", json!({"qq": "all"})),
            (Protocol::V11, user) => segment("at", json!({"qq": wire_id(version, user)?})),
            (Protocol::V12, "all") => segment("mention_all", json!({})),
            (Protocol::V12, user) => {
                segment("mention", json!({"user_id": wire_id(version, user)?}))
            }
        });
    }
    for item in &message.content {
        let output = match item {
            ContentItem::Text { text, .. } => segment("text", json!({"text": text})),
            ContentItem::Image {
                source, file_id, ..
            } => match version {
                Protocol::V11 => {
                    let file = match source {
                        ImageSource::Url(url) | ImageSource::Id(url) => url.clone(),
                        ImageSource::Path(path) => url::Url::from_file_path(path)
                            .map_err(|()| anyhow::anyhow!("OneBot 11 image path must be absolute"))?
                            .to_string(),
                        ImageSource::Base64(data) => format!("base64://{data}"),
                    };
                    segment("image", json!({"file": file}))
                }
                Protocol::V12 => segment(
                    "image",
                    json!({"file_id": file_id_for_image(source, file_id.as_deref())?}),
                ),
            },
            ContentItem::File {
                source, file_id, ..
            } if version == Protocol::V12 => {
                let file_id = file_id
                    .as_deref()
                    .or(match source {
                        FileSource::Id(id) => Some(id.as_str()),
                        _ => None,
                    })
                    .context("OneBot 12 file requires a file_id")?;
                segment("file", json!({"file_id": file_id}))
            }
            ContentItem::File { .. } => {
                bail!("OneBot 11 does not define a generic file message segment")
            }
            ContentItem::Other { kind, data } => {
                let data: Value =
                    serde_json::from_str(data).context("invalid custom message segment")?;
                ensure!(
                    data.is_object(),
                    "custom message segment data must be an object"
                );
                segment(kind, data)
            }
        };
        segments.push(output);
        if let ContentItem::Image {
            caption: Some(caption),
            ..
        } = item
        {
            segments.push(segment("text", json!({"text": caption})));
        }
    }
    ensure!(!segments.is_empty(), "no OneBot message segments to send");
    Ok(segments)
}

fn file_id_for_image<'a>(source: &'a ImageSource, file_id: Option<&'a str>) -> Result<&'a str> {
    file_id
        .or(match source {
            ImageSource::Id(id) => Some(id.as_str()),
            _ => None,
        })
        .context("OneBot 12 image requires a file_id")
}

pub(crate) fn action(
    connection: &Connection,
    event_type: &EventType,
    message: &Message,
) -> Result<Value> {
    let version = connection.version;
    let (action, params) = match event_type {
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
            (action, json!({"message_id": wire_id(version, message_id)?}))
        }
        EventType::Message => {
            let message_value = outgoing_segments(version, message)?;
            let chat_id = wire_id(version, &message.chat.id)?;
            let (action, detail, mut params) = match &message.chat.kind {
                Some(ChatType::Private) => {
                    ("send_private_msg", "private", json!({"user_id": chat_id}))
                }
                Some(ChatType::Group) => ("send_group_msg", "group", json!({"group_id": chat_id})),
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
            if version == Protocol::V12 {
                params["detail_type"] = json!(detail);
                ("send_message", params)
            } else {
                (action, params)
            }
        }
        _ => bail!("unsupported OneBot outgoing event type"),
    };
    let mut request = json!({"action": action, "params": params});
    if version == Protocol::V12 {
        let chat_extra = &message.chat.extra;
        let identity = chat_extra
            .get(PLATFORM)
            .zip(chat_extra.get(SELF_ID))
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
    Ok(request)
}
