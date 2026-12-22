use serde_json::Value;

fn length(value: &Value) -> u64 {
    value
        .as_str()
        .map_or(0, |text| text.encode_utf16().count() as u64)
}

fn content_chars(content: &Value) -> u64 {
    if content.is_string() {
        return length(content);
    }
    content
        .as_array()
        .into_iter()
        .flatten()
        .map(|block| match block["type"].as_str() {
            Some("text") => length(&block["text"]),
            Some("image") => 4800 + crate::ai::image::coordinate_hint(block)
                .map_or(0, |hint| hint.encode_utf16().count() as u64),
            _ => 0,
        })
        .sum()
}

pub fn estimate(message: &Value) -> u64 {
    let chars = match message["role"].as_str() {
        Some("system") => super::super::context::CHECKPOINT_NOTICE.encode_utf16().count() as u64
            + message.to_string().encode_utf16().count() as u64,
        Some("user" | "custom" | "toolResult") => content_chars(&message["content"]),
        Some("assistant") => message["content"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|block| match block["type"].as_str() {
                Some("text") => length(&block["text"]),
                Some("thinking") => length(&block["thinking"]),
                Some("toolCall") => {
                    length(&block["name"])
                        + block["arguments"].to_string().encode_utf16().count() as u64
                }
                _ => 0,
            })
            .sum(),
        Some("bashExecution") => length(&message["command"]) + length(&message["output"]),
        Some("branchSummary" | "compactionSummary") => length(&message["summary"])
            + message.get("systemMessage").map_or(0, |checkpoint| {
                super::super::context::CHECKPOINT_NOTICE.encode_utf16().count() as u64
                    + checkpoint.to_string().encode_utf16().count() as u64
            }),
        _ => 0,
    };
    chars.div_ceil(4)
}

fn usage(message: &Value) -> Option<u64> {
    if message["role"] != "assistant"
        || matches!(message["stopReason"].as_str(), Some("error" | "aborted"))
    {
        return None;
    }
    let raw = message.get("usage")?.as_object()?;
    if let Some(total) = raw
        .get("totalTokens")
        .and_then(Value::as_u64)
        .filter(|n| *n > 0)
    {
        return Some(total);
    }
    let mut total = 0u64;
    for key in ["input", "output", "cacheRead", "cacheWrite"] {
        let value = raw.get(key)?;
        total = total.checked_add(if value.is_null() { 0 } else { value.as_u64()? })?;
    }
    (total > 0).then_some(total)
}

pub fn context(messages: &[Value]) -> u64 {
    if let Some((index, tokens)) = messages
        .iter()
        .enumerate()
        .rev()
        .find_map(|(i, message)| usage(message).map(|tokens| (i, tokens)))
    {
        tokens.saturating_add(messages[index + 1..].iter().map(estimate).sum())
    } else {
        messages.iter().map(estimate).sum()
    }
}

pub fn current(entries: &[&Value], messages: &[Value]) -> u64 {
    let entries = crate::session::context::effective_ancestry(entries.to_vec());
    let Some(boundary) = entries
        .iter()
        .rposition(|entry| matches!(entry["type"].as_str(), Some("compaction" | "context_omission" | "context_edit")))
    else {
        return context(messages);
    };
    let fresh: Vec<_> = entries[boundary + 1..]
        .iter()
        .filter_map(|entry| crate::session::context::project(entry))
        .collect();
    if fresh.iter().any(|message| usage(message).is_some()) {
        context(&fresh)
    } else {
        messages.iter().map(estimate).sum()
    }
}

pub fn current_request(entries: &[&Value], messages: &[Value], request: &crate::ai::client::Request) -> u64 {
    let prepared = ox_ai::context_tokens::canonical_request(&request.messages, &request.tools);
    let hints = request.messages.iter()
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .filter(|block| block["type"] == "image")
        .filter_map(crate::ai::image::coordinate_hint)
        .map(|hint| (hint.encode_utf16().count() as u64).div_ceil(4))
        .fold(0u64, u64::saturating_add);
    current(entries, messages).max(prepared.saturating_add(hints))
}
