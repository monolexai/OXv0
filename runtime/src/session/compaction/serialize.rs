use serde_json::Value;

fn text(content: &Value, separator: &str) -> String {
    if let Some(text) = content.as_str() {
        return text.into();
    }
    content
        .as_array()
        .into_iter()
        .flatten()
        .filter(|block| block["type"] == "text")
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join(separator)
}

pub fn conversation(messages: Vec<Value>) -> Result<String, String> {
    let messages = crate::session::context::to_model(messages);
    let mut parts = Vec::new();
    let mut bytes = 0;
    for message in messages {
        let mut current = Vec::new();
        match message["role"].as_str() {
            Some("user") => {
                let content = text(&message["content"], "");
                if !content.is_empty() {
                    current.push(format!("[User]: {content}"));
                }
            }
            Some("assistant") => {
                let Some(blocks) = message["content"].as_array() else { continue; };
                let mut thinking = Vec::new();
                let mut calls = Vec::new();
                for block in blocks {
                    match block["type"].as_str() {
                        Some("thinking") => {
                            let Some(text) = block["thinking"].as_str() else { continue; };
                            thinking.push(text);
                        }
                        Some("toolCall") => {
                            let Some(args) = block["arguments"].as_object() else { continue; };
                            let Some(name) = block["name"].as_str() else { continue; };
                            let args = args
                                .iter()
                                .map(|(key, value)| format!("{key}={value}"))
                                .collect::<Vec<_>>()
                                .join(", ");
                            calls.push(format!("{name}({args})"));
                        }
                        Some("text") => {}
                        _ => {}
                    }
                }
                if !thinking.is_empty() {
                    current.push(format!("[Assistant thinking]: {}", thinking.join("\n")));
                }
                if blocks.iter().any(|block| block["type"] == "text") {
                    current.push(format!("[Assistant]: {}", text(&message["content"], "\n")));
                }
                if !calls.is_empty() {
                    current.push(format!("[Assistant tool calls]: {}", calls.join("; ")));
                }
            }
            Some("toolResult") => {
                let content = text(&message["content"], "");
                if !content.is_empty() {
                    let count = content.encode_utf16().count();
                    let content = if count > 2000 {
                        let prefix: Vec<_> = content.encode_utf16().take(2000).collect();
                        format!(
                            "{}\n\n[... {} more characters truncated]",
                            String::from_utf16_lossy(&prefix),
                            count - 2000
                        )
                    } else {
                        content
                    };
                    current.push(format!("[Tool result]: {content}"));
                }
            }
            _ => continue,
        }
        bytes += current.iter().map(|part| part.len() + 2).sum::<usize>();
        if bytes > 8 * 1024 * 1024 {
            return Err("serialized conversation exceeds 8 MiB".into());
        }
        parts.extend(current);
    }
    Ok(parts.join("\n\n"))
}
