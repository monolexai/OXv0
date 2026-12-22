pub mod files;
pub mod prompt;
pub mod result;
pub mod serialize;
pub mod settings;
pub mod tokens;
use serde::Serialize;
use serde_json::Value;

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Settings {
    pub enabled: bool,
    pub reserve_tokens: u32,
    pub keep_recent_tokens: u64,
    #[serde(skip)]
    pub chosen: bool,
}
impl Default for Settings {
    fn default() -> Self {
        Self {
            enabled: true,
            reserve_tokens: 16384,
            keep_recent_tokens: 20000,
            chosen: false,
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Preparation {
    pub first_kept_entry_id: String,
    pub messages_to_summarize: Vec<Value>,
    pub turn_prefix_messages: Vec<Value>,
    pub is_split_turn: bool,
    pub tokens_before: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub previous_summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_message: Option<Value>,
    pub details: files::Files,
    pub settings: Settings,
}

fn message(entry: &Value) -> Option<Value> {
    if entry["type"] == "compaction" {
        None
    } else {
        super::context::project(entry)
    }
}

fn prepared_messages(entries: &[&Value]) -> Vec<Value> {
    entries.iter().flat_map(|entry| {
        if entry["type"] == "child_bootstrap" {
            entry["binding"]["data"]["context"]["messages"].as_array().cloned().unwrap_or_default()
        } else {
            message(entry).into_iter().collect()
        }
    }).collect()
}
fn starts_turn(entry: &Value) -> bool {
    message(entry).is_some_and(|message| {
        matches!(
            message["role"].as_str(),
            Some("user" | "bashExecution" | "custom" | "branchSummary" | "compactionSummary")
        )
    })
}

#[derive(Debug, PartialEq, Eq)]
pub struct Cut {
    pub first_kept: usize,
    pub turn_start: Option<usize>,
}

pub fn cut(entries: &[&Value], start: usize, keep_tokens: u64) -> Cut {
    let points: Vec<_> = entries
        .iter()
        .enumerate()
        .skip(start)
        .filter_map(|(index, entry)| {
            message(entry)
                .filter(|message| {
                    matches!(
                        message["role"].as_str(),
                        Some(
                            "user"
                                | "assistant"
                                | "bashExecution"
                                | "custom"
                                | "branchSummary"
                                | "compactionSummary"
                        )
                    )
                })
                .map(|_| index)
        })
        .collect();
    let Some(&first) = points.first() else {
        return Cut {
            first_kept: start,
            turn_start: None,
        };
    };
    let mut accumulated = 0u64;
    let mut first_kept = first;
    for index in (start..entries.len()).rev() {
        let size = super::context::project(entries[index])
            .as_ref()
            .map_or(0, tokens::estimate);
        if size == 0 {
            continue;
        }
        accumulated = accumulated.saturating_add(size);
        if accumulated >= keep_tokens {
            if let Some(&point) = points.iter().find(|point| **point >= index) {
                first_kept = point;
            }
            break;
        }
    }
    while first_kept > start {
        let previous = entries[first_kept - 1];
        if previous["type"] == "compaction" || super::context::project(previous).is_some() {
            break;
        }
        first_kept -= 1;
    }
    let turn_start = if starts_turn(entries[first_kept]) {
        None
    } else {
        (start..=first_kept)
            .rev()
            .find(|index| starts_turn(entries[*index]))
    };
    Cut {
        first_kept,
        turn_start,
    }
}

pub fn prepare(entries: &[&Value], settings: &Settings) -> Result<Preparation, String> {
    let ancestry = entries;
    if entries
        .last()
        .is_some_and(|entry| entry["type"] == "compaction")
    {
        return Err("Already compacted".into());
    }
    let selected = super::context::select_entries(entries.to_vec(), &[]);
    let projected = super::context::project_entries(selected.clone());
    let tokens_before = tokens::current(entries, &projected);
    let effective = super::context::materialize_entries(&selected);
    let entries: Vec<&Value> = effective.iter().map(|entry| entry.as_ref()).collect();
    let previous = entries
        .iter()
        .rposition(|entry| entry["type"] == "compaction");
    let system_message = projected.iter().rev()
        .find(|message| message["role"] == "compactionSummary")
        .and_then(|message| message.get("systemMessage"));
    let start = previous.map_or(0, |index| index + 1);
    let mut cut = cut(&entries, start, settings.keep_recent_tokens);
    if cut.first_kept == start && cut.turn_start.is_none() {
        if let Some(recovery) = omitted_attempt_cut(ancestry, &entries, start, settings.keep_recent_tokens) {
            cut = recovery;
        }
    }
    let first_kept_entry_id = entries
        .get(cut.first_kept)
        .and_then(|entry| entry["id"].as_str())
        .filter(|id| !id.is_empty())
        .ok_or("Nothing to compact (session too small)")?
        .to_owned();
    let history_end = cut.turn_start.unwrap_or(cut.first_kept);
    let messages_to_summarize = prepared_messages(&entries[start..history_end]);
    let turn_prefix_messages: Vec<_> = cut.turn_start.map_or_else(Vec::new, |turn| {
        prepared_messages(&entries[turn..cut.first_kept])
    });
    if messages_to_summarize.is_empty() && turn_prefix_messages.is_empty() {
        return Err("Nothing to compact (session too small)".into());
    }
    let details = files::Files::collect(
        previous.map(|index| entries[index]),
        messages_to_summarize.iter().chain(&turn_prefix_messages),
    );
    Ok(Preparation {
        first_kept_entry_id,
        messages_to_summarize,
        turn_prefix_messages,
        is_split_turn: cut.turn_start.is_some(),
        tokens_before,
        previous_summary: previous
            .and_then(|index| entries[index]["summary"].as_str())
            .map(str::to_owned),
        system_message: system_message.cloned(),
        details,
        settings: settings.clone(),
    })
}

fn omitted_attempt_cut(ancestry: &[&Value], effective: &[&Value], start: usize, keep: u64) -> Option<Cut> {
    let user_index = start + effective.get(start..)?.iter().position(|entry|
        message(entry).is_some() || matches!(entry["type"].as_str(), Some("child_bootstrap" | "compaction")))?;
    let user = effective.get(user_index)?;
    let projected = message(user)?;
    if projected["role"] != "user" || tokens::estimate(&projected) < keep { return None; }
    let source = ancestry.iter().position(|entry| entry["id"] == user["id"])?;
    let suffix = &ancestry[source + 1..];
    let mut omitted = std::collections::HashSet::new();
    let mut anchor = None;
    let mut length_attempt = false;
    for entry in suffix.iter().rev() {
        if entry["type"] == "context_omission" {
            omitted.extend(entry["entryIds"].as_array()?.iter().filter_map(Value::as_str));
            if anchor.is_none() { anchor = entry["id"].as_str(); }
        } else if entry["type"] == "context_edit" {
            if !entry["replacement"].is_null()
                && !entry["targetId"].as_str().is_some_and(|id| omitted.contains(id)) {
                return None;
            }
        } else if entry["type"] == "child_bootstrap" || entry["type"] == "compaction" {
            return None;
        } else if let Some(projected) = message(entry) {
            if !entry["id"].as_str().is_some_and(|id| omitted.contains(id))
                || !matches!(projected["role"].as_str(), Some("assistant" | "toolResult")) {
                return None;
            }
            length_attempt |= projected["role"] == "assistant" && projected["stopReason"] == "length";
        }
    }
    if !length_attempt { return None; }
    let anchor = anchor?;
    let first_kept = effective.iter().position(|entry| entry["id"] == anchor)?;
    (first_kept > user_index).then_some(Cut { first_kept, turn_start: Some(user_index) })
}
