use serde_json::{Map, Value, json};

pub(crate) fn parse(mut input: &str) -> Vec<Value> {
    let mut segments = Vec::new();
    while let Some((text, rest)) = input.split_once("[CQ:") {
        let Some((code, remaining)) = rest.split_once(']') else {
            break;
        };
        if !text.is_empty() {
            segments.push(text_segment(text));
        }
        let mut fields = code.split(',');
        let kind = fields.next().unwrap_or_default();
        let data: Option<Map<String, Value>> = fields
            .map(|field| {
                let (key, value) = field.split_once('=')?;
                Some((
                    key.to_owned(),
                    json!(unescape(&value.replace("&#44;", ","))),
                ))
            })
            .collect();
        if let Some(data) = data.filter(|_| !kind.is_empty()) {
            segments.push(json!({"type": kind, "data": data}));
        } else {
            segments.push(text_segment(
                &input[text.len()..input.len() - remaining.len()],
            ));
        }
        input = remaining;
    }
    if !input.is_empty() {
        segments.push(text_segment(input));
    }
    segments
}

fn text_segment(text: &str) -> Value {
    json!({"type": "text", "data": {"text": unescape(text)}})
}

fn unescape(value: &str) -> String {
    value
        .replace("&#91;", "[")
        .replace("&#93;", "]")
        .replace("&amp;", "&")
}
