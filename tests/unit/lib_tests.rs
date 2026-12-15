use serde_json::json;
use snb_core::event::{ChatType, ContentItem, EventType};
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
fn validates_template_and_reverse_configuration() {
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
}

#[test]
fn onebot11_cq_command_round_trips_group_route_and_reply() {
    let connection = connection("11");
    let event = protocol::receive(&connection, json!({
        "post_type": "message", "message_type": "group",
        "message_id": -413, "user_id": 789, "group_id": 77,
        "message": "[CQ:reply,id=123][CQ:at,qq=456]/echo a&amp;b [CQ:image,file=a&#44;b&amp;#44;]",
        "sender": {"nickname": "Nick", "card": "Card", "role": "member"}
    })).unwrap();
    let command = event.command.unwrap();
    assert_eq!(
        (command.cmd.as_str(), command.args.as_str()),
        ("echo", "a&b ")
    );
    assert_eq!(event.reply_plugin.as_deref(), Some("onebot"));
    let mut message = event.message.unwrap();
    assert_eq!(message.chat.kind, Some(ChatType::Group));
    assert_eq!(message.chat.extra[protocol::CONNECTION], "test");
    assert_eq!(message.at, ["456"]);
    assert_eq!(message.reply_to.as_deref(), Some("123"));
    assert!(message.is_admin);
    assert!(
        matches!(&message.content[1], ContentItem::Image { file_id: Some(id), .. } if id == "a,b&#44;")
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
fn onebot12_channel_routes_actions_to_the_correct_bot() {
    let connection = connection("12");
    let event = protocol::receive(
        &connection,
        json!({
            "id": "event42", "type": "message", "detail_type": "channel",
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
    assert_eq!(message.chat.kind, Some(ChatType::Channel));
    let send = protocol::action(&connection, &EventType::Message, &message).unwrap();
    assert_eq!(
        send["self"],
        json!({"platform": "example", "user_id": "bot"})
    );
    assert_eq!(send["action"], "send_message");
    assert_eq!(send["params"]["guild_id"], "guild");
    assert_eq!(send["params"]["channel_id"], "general");
    assert_eq!(send["params"]["message"][0]["type"], "mention_all");
    assert_eq!(send["params"]["message"][2]["data"]["file_id"], "file");
    let recall = protocol::action(&connection, &EventType::MessageDelete, &message).unwrap();
    assert_eq!(recall["action"], "delete_message");
    assert_eq!(recall["params"]["message_id"], "abc");
    assert_eq!(recall["self"], send["self"]);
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
