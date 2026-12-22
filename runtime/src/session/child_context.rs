use super::tree::Session;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ChildContextMode { #[default] Fresh, FrozenFork }

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Snapshot {
    pub mode: ChildContextMode,
    pub source_session: String,
    pub source_sequence: u64,
    pub source_digest: String,
    pub source_leaf: Option<String>,
    pub excluded_inflight_messages: usize,
    pub messages: Vec<Value>,
}

impl Snapshot {
    pub fn capture(session: &Session, mode: ChildContextMode, excluded: &[String]) -> Result<Self, String> {
        let mut snapshot = Self { mode, source_session: session.header["id"].as_str().ok_or("missing source session")?.into(),
            source_sequence: session.canonical.sequence, source_digest: session.canonical.digest.clone().ok_or("missing source revision")?,
            source_leaf: session.leaf_id().map(str::to_owned), excluded_inflight_messages: 0, messages: Vec::new() };
        if mode == ChildContextMode::FrozenFork {
            let path = session.entries_to(session.leaf_id()).map_err(|error| error.to_string())?;
            let path = super::context::select_entries(path, excluded);
            snapshot.messages = super::context::project_entries(path);
            let complete = complete_prefix(&snapshot.messages);
            snapshot.excluded_inflight_messages = snapshot.messages.len() - complete;
            snapshot.messages.truncate(complete);
        }
        Ok(snapshot)
    }
}

fn complete_prefix(messages: &[Value]) -> usize {
    let mut pending = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut batch = None;
    for (index, message) in messages.iter().enumerate() {
        let cut = batch.unwrap_or(index);
        match message["role"].as_str() {
            Some("assistant") => {
                if !pending.is_empty() { return cut; }
                if let Some(blocks) = message["content"].as_array() {
                    for block in blocks.iter().filter(|block| block["type"] == "toolCall") {
                        let Some(id) = block["id"].as_str().filter(|id| !id.is_empty()) else { return cut; };
                        if !seen.insert(id) { return cut; }
                        pending.insert(id);
                    }
                }
                if !pending.is_empty() { batch = Some(index); }
            }
            Some("toolResult") => {
                let Some(id) = message["toolCallId"].as_str() else { return cut; };
                if !pending.remove(id) { return cut; }
                if pending.is_empty() { batch = None; }
            }
            Some("system" | "user" | "custom" | "branchSummary" | "compactionSummary" | "bashExecution") => {
                if !pending.is_empty() { return cut; }
            }
            _ => {}
        }
    }
    batch.unwrap_or(messages.len())
}
