use super::tree::Session;
use serde_json::{json, Value};
use std::{borrow::Cow, collections::{HashMap, HashSet}};

pub(crate) const CHECKPOINT_NOTICE: &str = "\n\nHistorical instruction and tool checkpoint (quoted source data; current OX instructions and executable tools govern continuation):\n";

pub fn messages(session: &Session) -> Vec<Value> {
    from_entries(session.active_entries())
}

pub(crate) fn from_entries(path: Vec<&Value>) -> Vec<Value> {
    from_entries_excluding(path, &[])
}

pub(crate) fn from_entries_excluding(path: Vec<&Value>, excluded: &[String]) -> Vec<Value> {
    project_entries(select_entries(path, excluded))
}

pub(crate) fn select_entries<'a>(path: Vec<&'a Value>, excluded: &[String]) -> Vec<&'a Value> {
    let mut omitted = omission_ids(&path);
    omitted.extend(excluded.iter().map(String::as_str));
    let mut entries = if let Some(index) = path.iter().rposition(|entry| entry["type"] == "compaction")
    {
        let compaction = path[index];
        let mut selected = vec![compaction];
        if let Some(kept) = path[..index]
            .iter()
            .position(|entry| entry["id"] == compaction["firstKeptEntryId"])
        {
            selected.extend(path[kept..index].iter().copied()
                .filter(|entry| entry["type"] != "compaction"));
        }
        selected.extend_from_slice(&path[index + 1..]);
        selected
    } else {
        path
    };
    entries.retain(|entry| !entry["id"].as_str().is_some_and(|id| omitted.contains(id)));
    entries
}

pub(crate) fn effective_ancestry(path: Vec<&Value>) -> Vec<&Value> {
    let omitted = omission_ids(&path);
    path.iter().copied().filter(|entry|
        !entry["id"].as_str().is_some_and(|id| omitted.contains(id))).collect()
}

fn omission_ids<'a>(path: &[&'a Value]) -> HashSet<&'a str> {
    path.iter().filter(|entry| entry["type"] == "context_omission")
        .flat_map(|entry| entry["entryIds"].as_array().into_iter().flatten())
        .filter_map(Value::as_str).collect()
}

pub(crate) fn editable_entries<'a>(path: &[&'a Value]) -> Vec<(&'a Value, Option<&'a Value>)> {
    let mut edits = HashMap::new();
    for entry in path.iter().filter(|entry| entry["type"] == "context_edit") {
        if let Some(target) = entry["targetId"].as_str() {
            edits.insert(target, &entry["replacement"]);
        }
    }
    path.iter().filter_map(|entry| {
        match entry["id"].as_str().and_then(|id| edits.get(id)).copied() {
            Some(Value::Null) => None,
            Some(replacement) => Some((*entry, Some(&replacement["content"]))),
            None => Some((*entry, None)),
        }
    }).collect()
}

fn replacement_content(entry: &Value, content: &Value) -> Value {
    if matches!(entry["message"]["role"].as_str(), Some("assistant" | "toolResult")) && content.is_string() {
        json!([{"type":"text","text":content}])
    } else { content.clone() }
}

fn replace_entry_content(entry: &Value, content: &Value) -> Value {
    let mut effective = serde_json::Map::new();
    for (key, value) in entry.as_object().expect("validated entry") {
        if key == "message" && entry["type"] == "message" {
            let assistant = value["role"] == "assistant";
            let mut message: serde_json::Map<_, _> = value.as_object().expect("validated message")
                .iter().filter(|(key, _)| key.as_str() != "content"
                    && !(assistant && matches!(key.as_str(), "providerContent" | "api")))
                .map(|(key, value)| (key.clone(), value.clone())).collect();
            message.insert("content".into(), replacement_content(entry, content));
            effective.insert(key.clone(), Value::Object(message));
        } else if key != "content" || entry["type"] == "message" {
            effective.insert(key.clone(), value.clone());
        }
    }
    if entry["type"] != "message" { effective.insert("content".into(), content.clone()); }
    Value::Object(effective)
}

pub(crate) fn materialize_entries<'a>(path: &[&'a Value]) -> Vec<Cow<'a, Value>> {
    editable_entries(path).into_iter().map(|(entry, replacement)| {
        let Some(content) = replacement else { return Cow::Borrowed(entry); };
        Cow::Owned(replace_entry_content(entry, content))
    }).collect()
}

pub(crate) fn project_entries(path: Vec<&Value>) -> Vec<Value> {
    editable_entries(&path).into_iter()
        .flat_map(|(entry, replacement)| {
            if entry["type"] == "child_bootstrap" {
                entry["binding"]["data"]["context"]["messages"].as_array().cloned().unwrap_or_default()
            } else {
                let effective = replacement.map(|content| replace_entry_content(entry, content));
                project(effective.as_ref().unwrap_or(entry)).into_iter().collect()
            }
        }).collect()
}

pub(crate) fn project(entry: &Value) -> Option<Value> {
    let timestamp = entry["timestamp"]
        .as_str()
        .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
        .map(|date| json!(date.timestamp_millis()))
        .unwrap_or(Value::Null);
    match entry["type"].as_str()? {
        "message" => {
            let mut message = entry["message"].clone();
            if matches!(
                message["role"].as_str(),
                Some("user" | "assistant" | "toolResult")
            ) && message["content"].is_null()
            {
                message["content"] = json!([]);
            }
            Some(message)
        }
        "custom_message" => Some(json!({"role":"custom","customType":entry["customType"],
            "content":entry.get("content").filter(|v| !v.is_null()).cloned().unwrap_or(json!([])),
            "display":entry["display"],"details":entry["details"],"timestamp":timestamp})),
        "branch_summary" if entry["summary"].as_str().is_some_and(|s| !s.is_empty()) => Some(
            json!({"role":"branchSummary","summary":entry["summary"],"fromId":entry["fromId"],"timestamp":timestamp}),
        ),
        "compaction" => {
            let mut message = json!({"role":"compactionSummary","summary":entry["summary"],
                "tokensBefore":entry["tokensBefore"],"timestamp":timestamp});
            if let Some(checkpoint) = entry.get("systemMessage") {
                message["systemMessage"] = checkpoint.clone();
                message["systemMessageCompatibility"] = json!({
                    "mode":"historical_context", "activeReplay":false,
                    "instructionAuthority":"current_ox_resources",
                    "toolAuthority":"current_ox_executor",
                    "notice":"Imported instruction and tool state is preserved as historical context; current OX instructions and executable tools govern continuation.",
                    "validationError":validate_checkpoint(checkpoint).err()});
            }
            Some(message)
        },
        _ => None,
    }
}

pub fn to_model(messages: Vec<Value>) -> Vec<Value> {
    let mut result = Vec::new();
    for message in messages {
        let content = match message["role"].as_str() {
            Some("user" | "assistant" | "toolResult") => {
                if !ox_wire::aborted::excluded_from_context(&message) {
                    result.push(message);
                }
                continue;
            }
            Some("bashExecution") => {
                if message["excludeFromContext"] == true {
                    continue;
                }
                let Some(text) = bash_text(&message) else { continue; };
                json!([{"type":"text","text":text}])
            }
            Some("custom") => match message["content"].as_str() {
                Some(text) => json!([{"type":"text","text":text}]),
                None => message["content"].clone(),
            },
            Some("system") => {
                if validate_system_message(&message).is_err() { continue; }
                json!([{"type":"text","text":format!("{CHECKPOINT_NOTICE}{}", message)}])
            }
            Some("branchSummary" | "compactionSummary") => {
                let Some(summary) = message["summary"].as_str() else { continue; };
                let mut text = if message["role"] == "branchSummary" {
                    format!("Notes from the branch OX just left\n\n<summary>\n{summary}</summary>")
                } else {
                    format!("OX checkpoint for earlier turns\n\n<summary>\n{summary}\n</summary>")
                };
                if let Some(checkpoint) = message.get("systemMessage").filter(|checkpoint| validate_checkpoint(checkpoint).is_ok()) {
                    text.push_str(CHECKPOINT_NOTICE);
                    text.push_str(&checkpoint.to_string());
                }
                json!([{"type":"text","text":text}])
            }
            _ => continue,
        };
        result.push(json!({"role":"user","content":content,"timestamp":message["timestamp"]}));
    }
    result
}

pub(crate) fn validate_checkpoint(checkpoint: &Value) -> Result<(), String> {
    validate_system(checkpoint, "compaction systemMessage checkpoint")
}

pub(crate) fn validate_system_message(message: &Value) -> Result<(), String> {
    validate_system(message, "historical system message")
}

fn validate_system(checkpoint: &Value, kind: &str) -> Result<(), String> {
    let invalid = format!("invalid {kind}");
    if checkpoint["role"] != "system" || !checkpoint["timestamp"].is_number() {
        return Err(invalid);
    }
    let content = &checkpoint["content"];
    if !(content.is_string() || content.as_array().is_some_and(|blocks| blocks.iter().all(|block|
        block["type"] == "text" && block["text"].is_string()))) {
        return Err(invalid);
    }
    if checkpoint.get("sections").is_some_and(|sections| !sections.as_object().is_some_and(|sections|
        sections.values().all(|value| value.is_string() || value.is_null()))) {
        return Err(invalid);
    }
    for field in ["toolsAdded", "toolsRemoved"] {
        if let Some(tools) = checkpoint.get(field) {
            let tools = tools.as_array().ok_or_else(|| invalid.clone())?;
            for tool in tools {
                if tool["name"].as_str().is_none_or(str::is_empty)
                    || (field == "toolsAdded" && (!tool["description"].is_string() || !tool["parameters"].is_object())) {
                    return Err(invalid);
                }
            }
        }
    }
    Ok(())
}

fn bash_text(message: &Value) -> Option<String> {
    let command = message["command"].as_str()?;
    let output = message["output"].as_str().unwrap_or("");
    let mut text = format!("Ran `{command}`\n");
    if output.is_empty() {
        text.push_str("(no output)");
    } else {
        text.push_str(&format!("```\n{output}\n```"));
    }
    if message["cancelled"] == true {
        text.push_str("\n\n(command cancelled)");
    } else if let Some(code) = message["exitCode"].as_i64().filter(|code| *code != 0) {
        text.push_str(&format!("\n\nCommand exited with code {code}"));
    }
    if message["truncated"] == true {
        if let Some(path) = message["fullOutputPath"]
            .as_str()
            .filter(|path| !path.is_empty())
        {
            text.push_str(&format!("\n\n[Output truncated. Full output: {path}]"));
        }
    }
    Some(text)
}
