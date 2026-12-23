use serde_json::json;
use snb_core::adapter::AdapterRequest;
use snb_core::event::{Chat, ChatType, ContentItem, Event, EventType, FileSource, ImageSource, Message};
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
use tokio_tungstenite::tungstenite::http::{StatusCode, header};

use crate::config::{Config, Connection};
use crate::{DEFAULT_CONFIG, protocol, transport};

fn connection(version: &str) -> Connection {
    Config::parse(&format!(
        r#"
[[connections]]
name = "test"
version = "{version}"
mode = "reverse"
listen = "127.0.0.1:6701"
path = "/bot"
access_token = "test+token"
admin_users = ["789"]
"#
    ))
    .unwrap()
    .connections
    .remove(0)
}

#[test]
fn validates_template_reverse_and_http_configurations() {
    assert_eq!(Config::parse(DEFAULT_CONFIG).unwrap().connections.len(), 1);
    let duplicated = format!("{DEFAULT_CONFIG}\n{DEFAULT_CONFIG}");
    assert!(Config::parse(&duplicated).is_err());
    let exposed = r#"
[[connections]]
name = "remote"
version = "12"
mode = "reverse"
listen = "0.0.0.0:6701"
"#;
    assert!(Config::parse(exposed).is_err());

    let http = r#"
[[connections]]
name = "http11"
version = "11"
mode = "http"
api_url = "http://127.0.0.1:5700"
webhook_listen = "127.0.0.1:5701"
webhook_path = "/webhook"
secret = "mysecret"
"#;
    assert_eq!(Config::parse(http).unwrap().connections.len(), 1);
}

#[test]
fn onebot11_cq_command_round_trips_group_route_and_reply() {
    let connection = connection("11");
    let event = protocol::receive(
        &connection,
        json!({
            "post_type": "message", "message_type": "group", "sub_type": "normal",
            "self_id": 99999, "time": 1700000000,
            "message_id": -413, "user_id": 789, "group_id": 77,
            "message": "[CQ:reply,id=123][CQ:at,qq=456]/echo a&amp;b [CQ:image,file=a&#44;b&amp;#44;]",
            "sender": {"nickname": "Nick", "card": "Card", "role": "member"}
        }),
    )
    .unwrap();
    let command = event.command.unwrap();
    assert_eq!(
        (command.cmd.as_str(), command.args.as_str()),
        ("echo", "a&b ")
    );
    assert_eq!(event.reply_plugin.as_deref(), Some("onebot"));
    assert_eq!(event.sub_type.as_deref(), Some("normal"));
    let mut message = event.message.unwrap();
    assert_eq!(message.chat.kind, Some(ChatType::Group));
    assert_eq!(message.chat.extra[protocol::CONNECTION], "test");
    assert_eq!(message.self_id.as_deref(), Some("99999"));
    assert_eq!(message.timestamp, Some(1_700_000_000));
    assert_eq!(message.at, ["456"]);
    assert_eq!(message.reply_to.as_deref(), Some("123"));
    assert!(message.is_admin);
    assert!(matches!(
        &message.content[0],
        ContentItem::Mention { user_id: Some(id), .. } if id == "456"
    ));
    assert!(
        matches!(&message.content[2], ContentItem::Image { file_id: Some(id), .. } if id == "a,b&#44;")
    );

    message.reply_to = message.id;
    message.id = None;
    message.at.clear();
    message.content = vec![ContentItem::text("reply")];
    assert_eq!(
        protocol::action(&connection, &EventType::Message, &message).unwrap(),
        json!({
            "action": "send_group_msg",
            "params": {"group_id": 77, "message": [
                {"type": "reply", "data": {"id": -413}},
                {"type": "text", "data": {"text": "reply"}}
            ]}
        })
    );
}

#[test]
fn onebot12_channel_preserves_inline_mentions_and_routes_actions() {
    let connection = connection("12");
    let event = protocol::receive(
        &connection,
        json!({
            "id": "event42", "type": "message", "detail_type": "channel",
            "time": 1700000123,
            "message_id": "abc", "user_id": "user", "guild_id": "guild", "channel_id": "general",
            "self": {"platform": "example", "user_id": "bot"},
            "message": [
                {"type": "text", "data": {"text": "hi"}},
                {"type": "mention_all", "data": {}},
                {"type": "file", "data": {"file_id": "file"}}
            ]
        }),
    )
    .unwrap();
    let message = event.message.unwrap();
    assert_eq!(event.event_type, EventType::Message);
    assert!(!message.is_admin);
    assert!(message.is_mentioning_all());
    assert_eq!(message.self_id.as_deref(), Some("bot"));
    assert_eq!(message.timestamp, Some(1_700_000_123));
    assert_eq!(message.chat.kind, Some(ChatType::Channel));
    let send = protocol::action(&connection, &EventType::Message, &message).unwrap();
    assert_eq!(
        send["self"],
        json!({"platform": "example", "user_id": "bot"})
    );
    assert_eq!(send["action"], "send_message");
    assert_eq!(send["params"]["guild_id"], "guild");
    assert_eq!(send["params"]["channel_id"], "general");
    // Exact inline order preserved: text -> mention_all -> file
    assert_eq!(send["params"]["message"][0]["type"], "text");
    assert_eq!(send["params"]["message"][1]["type"], "mention_all");
    assert_eq!(send["params"]["message"][2]["data"]["file_id"], "file");
    let recall = protocol::action(&connection, &EventType::MessageDelete, &message).unwrap();
    assert_eq!(recall["action"], "delete_message");
    assert_eq!(recall["params"]["message_id"], "abc");
    assert_eq!(recall["self"], send["self"]);
}

#[test]
fn notice_request_and_meta_map_to_first_class_event_types() {
    let conn11 = connection("11");
    let notice = protocol::receive(
        &conn11,
        json!({
            "post_type": "notice",
            "notice_type": "group_increase",
            "sub_type": "approve",
            "self_id": 99999,
            "time": 1700000200,
            "group_id": 77,
            "user_id": 123,
            "operator_id": 456
        }),
    )
    .unwrap();
    assert_eq!(notice.event_type, EventType::Notice);
    assert_eq!(notice.sub_type.as_deref(), Some("group_increase.approve"));
    assert_eq!(notice.extra.get("operator_id").map(String::as_str), Some("456"));
    let msg = notice.message.unwrap();
    assert_eq!(msg.chat.id, "77");
    assert_eq!(msg.self_id.as_deref(), Some("99999"));

    let req = protocol::receive(
        &conn11,
        json!({
            "post_type": "request",
            "request_type": "friend",
            "self_id": 99999,
            "user_id": 555,
            "comment": "hello",
            "flag": "req_flag_1"
        }),
    )
    .unwrap();
    assert_eq!(req.event_type, EventType::Request);
    assert_eq!(req.sub_type.as_deref(), Some("friend"));
    assert_eq!(req.extra.get("flag").map(String::as_str), Some("req_flag_1"));

    let meta = protocol::receive(
        &conn11,
        json!({
            "post_type": "meta_event",
            "meta_event_type": "heartbeat",
            "self_id": 99999
        }),
    )
    .unwrap();
    assert_eq!(meta.event_type, EventType::Meta);
    assert_eq!(meta.sub_type.as_deref(), Some("heartbeat"));
}

#[test]
fn rich_media_voice_audio_video_location_round_trip() {
    let conn11 = connection("11");
    let ev11 = protocol::receive(
        &conn11,
        json!({
            "post_type": "message",
            "message_type": "private",
            "user_id": 100,
            "message_id": 1,
            "message": [
                {"type": "record", "data": {"file": "v1.amr", "url": "https://cdn/v1.amr"}},
                {"type": "video", "data": {"file": "m1.mp4"}},
                {"type": "location", "data": {"lat": 31.23, "lon": 121.47, "title": "SH", "content": "Bund"}}
            ]
        }),
    )
    .unwrap();
    let msg = ev11.message.unwrap();
    assert!(matches!(&msg.content[0], ContentItem::Voice { file_id: Some(f), .. } if f == "v1.amr"));
    assert!(matches!(&msg.content[1], ContentItem::Video { file_id: Some(f), .. } if f == "m1.mp4"));
    assert!(matches!(&msg.content[2], ContentItem::Location { latitude, longitude, .. } if (*latitude - 31.23).abs() < 1e-6 && (*longitude - 121.47).abs() < 1e-6));

    let out11 = protocol::action(&conn11, &EventType::Message, &msg).unwrap();
    assert_eq!(out11["params"]["message"][0]["type"], "record");
    assert_eq!(out11["params"]["message"][1]["type"], "video");
    assert_eq!(out11["params"]["message"][2]["type"], "location");
    assert_eq!(out11["params"]["message"][2]["data"]["lat"], 31.23);

    // OB12 Base64 voice/audio triggers UploadThenSend
    let conn12 = connection("12");
    let mut chat = Chat::new("100");
    chat.kind = Some(ChatType::Private);
    let mut ev12 = Event::message("plugin", "");
    ev12.message = Some(Message {
        chat,
        content: vec![ContentItem::Voice {
            source: FileSource::Base64("UklGRg==".into()),
            file_id: None,
            duration: Some(3),
        }],
        ..Message::default()
    });
    assert!(matches!(
        protocol::plan_outgoing(&conn12, &ev12).unwrap(),
        protocol::OutgoingPlan::UploadThenSend { uploads, .. } if uploads.len() == 1
    ));
}

#[test]
fn rpc_request_and_response_helpers() {
    let mut conn12 = connection("12");
    conn12.platform = Some("qq".into());
    conn12.self_id = Some("99999".into());
    let req = AdapterRequest::new("get_group_list", "{}");
    let wire = protocol::build_rpc_request(&conn12, &req).unwrap();
    assert_eq!(wire["action"], "get_group_list");
    assert_eq!(wire["self"], json!({"platform": "qq", "user_id": "99999"}));

    let ok = protocol::parse_rpc_response(&json!({
        "status": "ok",
        "retcode": 0,
        "data": [{"group_id": "555"}]
    }));
    assert!(ok.ok);
    assert_eq!(ok.code, 0);
    assert!(ok.data.contains("555"));

    let fail = protocol::parse_rpc_response(&json!({
        "status": "failed",
        "retcode": 10002,
        "message": "unsupported action",
        "data": null
    }));
    assert!(!fail.ok);
    assert_eq!(fail.code, 10002);
    assert_eq!(fail.message, "unsupported action");
}

#[test]
fn onebot12_reverse_negotiates_protocol_and_checks_authentication() {
    let connection = connection("12");
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("access_token", &connection.access_token)
        .finish();
    let uri = format!("/bot?{query}");
    let request = Request::builder()
        .uri(&uri)
        .header(header::SEC_WEBSOCKET_PROTOCOL, "13.example, 12.example")
        .body(())
        .unwrap();
    let response = transport::handshake(&connection, "/bot", &request, Response::new(())).unwrap();
    assert_eq!(
        response.headers()[header::SEC_WEBSOCKET_PROTOCOL],
        "12.example"
    );

    let unauthorized = Request::builder()
        .uri(&uri)
        .header(header::AUTHORIZATION, "Bearer incorrect")
        .body(())
        .unwrap();
    assert_eq!(
        transport::handshake(&connection, "/bot", &unauthorized, Response::new(()))
            .unwrap_err()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        transport::handshake(&connection, "/other", &request, Response::new(()))
            .unwrap_err()
            .status(),
        StatusCode::NOT_FOUND
    );
}

#[test]
fn onebot11_reverse_requires_a_combined_endpoint() {
    let connection = connection("11");
    let request = Request::builder()
        .uri("/bot")
        .header(header::AUTHORIZATION, "Bearer test+token")
        .header("x-client-role", "API")
        .body(())
        .unwrap();
    assert_eq!(
        transport::handshake(&connection, "/bot", &request, Response::new(()))
            .unwrap_err()
            .status(),
        StatusCode::BAD_REQUEST
    );
}

#[test]
fn trims_whitespace_and_checks_group_mention_requirement() {
    let mut conn = connection("11");
    conn.require_mention_in_group = true;
    conn.command_prefixes = vec!["/".into(), "!".into()];

    // Without mentioning self -> Message, not Command
    let no_at = protocol::receive(
        &conn,
        json!({
            "post_type": "message",
            "message_type": "group",
            "self_id": 99999,
            "message_id": 41,
            "group_id": 77,
            "user_id": 789,
            "message": [{"type": "text", "data": {"text": "!ping arg1"}}]
        }),
    )
    .unwrap();
    assert_eq!(no_at.event_type, EventType::Message);

    // Mentioning self -> Command
    let with_at = protocol::receive(
        &conn,
        json!({
            "post_type": "message",
            "message_type": "group",
            "self_id": 99999,
            "message_id": 42,
            "group_id": 77,
            "user_id": 789,
            "message": [
                {"type": "at", "data": {"qq": "99999"}},
                {"type": "text", "data": {"text": "  !ping arg1"}}
            ],
            "sender": {"nickname": "User", "role": "member"}
        }),
    )
    .unwrap();
    let cmd = with_at.command.unwrap();
    assert_eq!((cmd.cmd.as_str(), cmd.args.as_str()), ("ping", "arg1"));
    assert!(with_at.message.unwrap().is_mentioning_self());
}

#[test]
fn plans_onebot12_upload_file_and_onebot11_file_and_action_passthrough() {
    let conn12 = connection("12");
    let mut chat = Chat::new("77");
    chat.kind = Some(ChatType::Group);
    let mut ev12 = Event::message("plugin", "");
    ev12.message = Some(Message {
        chat: chat.clone(),
        content: vec![ContentItem::Image {
            source: ImageSource::Base64("AAAA".into()),
            file_id: None,
            caption: None,
        }],
        ..Message::default()
    });
    assert!(matches!(
        protocol::plan_outgoing(&conn12, &ev12).unwrap(),
        protocol::OutgoingPlan::UploadThenSend { uploads, .. } if uploads.len() == 1
    ));

    let conn11 = connection("11");
    let mut ev11 = Event::file_message(
        "plugin",
        FileSource::Url("https://example.com/a.txt".into()),
        Some("a.txt".into()),
    );
    ev11.message.as_mut().unwrap().chat = chat;
    match protocol::plan_outgoing(&conn11, &ev11).unwrap() {
        protocol::OutgoingPlan::Actions(acts) => {
            assert_eq!(acts[0]["action"], "upload_group_file");
            assert_eq!(acts[0]["params"]["group_id"], 77);
        }
        _ => panic!("expected upload_group_file action"),
    }

    let passthrough = Event::typed(
        EventType::Other(protocol::ACTION_EVENT_KIND.into()),
        "plugin",
        json!({"action": "get_group_list"}).to_string(),
    );
    match protocol::plan_outgoing(&conn12, &passthrough).unwrap() {
        protocol::OutgoingPlan::Actions(acts) => {
            assert_eq!(acts[0]["action"], "get_group_list");
            assert_eq!(acts[0]["params"], json!({}));
        }
        _ => panic!("expected passthrough action"),
    }
}
