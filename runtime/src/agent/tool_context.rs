use super::state::AgentState;
use crate::session::tree::Session;
use serde_json::{json, Value};

const MAX_BATCH_BYTES: usize = 256 * 1024;
const MAX_PAGE_BYTES: usize = 16 * 1024;
const IMAGE_UNITS: usize = 4800;

pub(super) fn batch_bytes(model: Option<&Value>) -> usize {
    model.and_then(|model| model["contextWindow"].as_u64())
        .map(|window| usize::try_from(window / 2).unwrap_or(usize::MAX).min(MAX_BATCH_BYTES))
        .unwrap_or(MAX_BATCH_BYTES)
}

pub(super) fn definition() -> Value {
    json!({"type":"function","function":{
        "name":"read_tool_result",
        "description":"Read a bounded UTF-8 JSON page of original tool-result content in the current session's active ancestry. Use the sessionId and entryId shown in a shortened preview. This does not access parent/other sessions or files. Concatenate pages using nextOffset to recover the exact original content JSON.",
        "parameters":{"type":"object","properties":{
            "sessionId":{"type":"string"},"entryId":{"type":"string"},
            "offset":{"type":"integer","minimum":0},
            "limit":{"type":"integer","minimum":4,"maximum":MAX_PAGE_BYTES}
        },"required":["sessionId","entryId"],"additionalProperties":false}
    }})
}

pub(super) fn read(session: &Session, arguments: &Value, page_budget: usize) -> Result<Value, String> {
    arguments.as_object().ok_or("read_tool_result arguments must be an object")?;
    let session_id = arguments["sessionId"].as_str().ok_or("sessionId is required")?;
    if session.header["id"].as_str() != Some(session_id) {
        return Err("tool-result source belongs to another session; parent/foreign archives are not accessible".into());
    }
    let entry_id = arguments["entryId"].as_str().ok_or("entryId is required")?;
    let entry = session.active_entries().into_iter().find(|entry|
        entry["id"] == entry_id && entry["type"] == "message" && entry["message"]["role"] == "toolResult")
        .ok_or("tool result is not in the current session's active ancestry")?;
    let offset = integer(arguments.get("offset"), 0, "offset")?;
    let limit = integer(arguments.get("limit"), MAX_PAGE_BYTES, "limit")?;
    if !(4..=MAX_PAGE_BYTES).contains(&limit) { return Err("limit must be 4..16384 bytes".into()); }
    if page_budget < 4 { return Err("model tool-context allocation cannot hold an archive page".into()); }
    let limit = limit.min(page_budget);
    let text = serde_json::to_string(&entry["message"]["content"]).map_err(|error| error.to_string())?;
    if offset > text.len() || !text.is_char_boundary(offset) {
        return Err("offset must be a UTF-8 byte boundary within the archived content JSON".into());
    }
    let mut end = offset.saturating_add(limit).min(text.len());
    while !text.is_char_boundary(end) { end -= 1; }
    Ok(json!({"sessionId":session_id,"entryId":entry_id,"format":"content-json",
        "offset":offset,"nextOffset":end,"totalBytes":text.len(),"eof":end==text.len(),
        "content":&text[offset..end]}))
}

fn integer(value: Option<&Value>, default: usize, name: &str) -> Result<usize, String> {
    value.map(|value| value.as_u64().and_then(|value| usize::try_from(value).ok())
        .ok_or_else(|| format!("{name} must be a non-negative integer"))).unwrap_or(Ok(default))
}

fn units(block: &Value) -> usize {
    match block["type"].as_str() {
        Some("text") => block["text"].as_str().map_or(0, str::len),
        Some("image") => IMAGE_UNITS.saturating_add(crate::ai::image::coordinate_hint(block)
            .map_or(0, |hint| hint.len())),
        _ => block.to_string().len(),
    }
}

fn prefix(text: &str, limit: usize) -> &str {
    let mut end = limit.min(text.len());
    while !text.is_char_boundary(end) { end -= 1; }
    &text[..end]
}

fn marker(session_id: &str, entry_id: &str) -> String {
    format!("[Shortened tool content; original archive: read_tool_result sessionId={session_id} entryId={entry_id}. Source-session access only.]")
}

fn preview(message: &Value, session_id: &str, entry_id: &str, quota: usize) -> Result<Option<Value>, String> {
    let content = match &message["content"] {
        Value::String(text) => vec![json!({"type":"text","text":text})],
        Value::Array(content) => content.clone(),
        _ => return Ok(None),
    };
    if content.iter().fold(0usize, |sum, block| sum.saturating_add(units(block))) <= quota {
        return Ok(None);
    }
    let marker = marker(session_id, entry_id);
    if marker.len() > quota {
        return Err("model tool-context allocation is too small for recoverable result references".into());
    }
    if message["toolName"] == "read_tool_result" {
        return Ok(Some(json!([{"type":"text","text":marker}])));
    }
    let mut remaining = quota - marker.len();
    let mut result = Vec::new();
    for block in content {
        if units(&block) <= remaining {
            remaining -= units(&block);
            result.push(block);
        } else if block["type"] == "text" {
            let text = prefix(block["text"].as_str().unwrap_or(""), remaining);
            remaining -= text.len();
            if !text.is_empty() { result.push(json!({"type":"text","text":text})); }
        }
    }
    result.push(json!({"type":"text","text":marker}));
    Ok(Some(Value::Array(result)))
}

pub(super) fn constrain(state: &mut AgentState, entry_id: &str, message: &Value, calls: usize) -> Result<bool, String> {
    let quota = batch_bytes(state.provider_model.as_ref()) / calls.max(1);
    let session_id = state.session.header["id"].as_str().ok_or("session identity unavailable")?;
    if let Some(content) = preview(message, session_id, entry_id, quota)? {
        replace(state, entry_id, content, quota)?;
        return Ok(true);
    }
    Ok(false)
}

fn replace(state: &mut AgentState, entry_id: &str, content: Value, quota: usize) -> Result<(), String> {
    state.session.append("context_edit", json!({"targetId":entry_id,
        "replacement":{"content":content},"reason":"tool_context_budget",
        "sourceSessionId":state.session.header["id"],"budgetBytes":quota})).map_err(|error| error.to_string())?;
    Ok(())
}

pub(super) fn validate_model(session: &Session, model: Option<&Value>) -> Result<(), String> {
    let entries = crate::session::context::select_entries(session.active_entries(), &[]);
    let effective = crate::session::context::materialize_entries(&entries);
    let mut calls = 1;
    for entry in effective {
        let message = &entry["message"];
        if message["role"] == "assistant" {
            calls = message["content"].as_array().map_or(1, |content|
                content.iter().filter(|block| block["type"] == "toolCall").count().max(1));
        } else if message["role"] == "toolResult" {
            let quota = batch_bytes(model) / calls;
            let size = message["content"].as_array().map_or_else(|| message["content"].as_str().map_or(0,str::len),
                |content| content.iter().fold(0usize, |sum, block| sum.saturating_add(units(block))));
            if size > quota && marker(session.header["id"].as_str().unwrap_or(""),entry["id"].as_str().unwrap_or("")).len() > quota {
                return Err(format!("model context is too small for recoverable references in a retained {calls}-call tool batch; compact the session with its previous model before switching"));
            }
        } else if message["role"] == "user" { calls = 1; }
    }
    Ok(())
}

pub(super) fn refresh(state: &mut AgentState) -> Result<(), String> {
    let entries = crate::session::context::select_entries(state.session.active_entries(), &[]);
    let edits: std::collections::HashMap<_,_> = entries.iter().filter(|entry| entry["type"] == "context_edit")
        .filter_map(|entry| Some((entry["targetId"].as_str()?, *entry))).collect();
    let effective = crate::session::context::materialize_entries(&entries);
    let session_id = state.session.header["id"].as_str().unwrap_or("");
    let mut calls = 1;
    let mut results = Vec::new();
    for entry in effective {
        let message = &entry["message"];
        if message["role"] == "assistant" {
            calls = message["content"].as_array().map_or(1, |content|
                content.iter().filter(|block| block["type"] == "toolCall").count().max(1));
        } else if message["role"] == "toolResult" {
            if let Some(id) = entry["id"].as_str() {
                let mut message = message.clone();
                let mut rebound = false;
                if let Some(edit) = edits.get(id).filter(|edit|edit["reason"]=="tool_context_budget") {
                    if let Some(origin) = edit["sourceSessionId"].as_str().filter(|origin|*origin!=session_id) {
                        if let Some(last) = message["content"].as_array_mut().and_then(|content|content.last_mut()) {
                            if last["type"]=="text" && last["text"]==marker(origin,id) {
                                last["text"] = json!(marker(session_id,id));
                                rebound = true;
                            }
                        }
                    }
                }
                results.push((id.to_owned(), message, calls, rebound));
            }
        } else if message["role"] == "user" { calls = 1; }
    }
    for (id, message, calls, rebound) in results {
        if !constrain(state, &id, &message, calls)? && rebound {
            replace(state, &id, message["content"].clone(), batch_bytes(state.provider_model.as_ref())/calls)?;
        }
    }
    Ok(())
}

