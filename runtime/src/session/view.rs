use super::tree::Session;
use serde_json::{json, Value};
use std::collections::HashMap;

pub(crate) fn thinking_choice(entry:&Value)->bool {
    entry["type"]=="thinking_level_change" || entry["type"]=="model_change"
        &&entry["role"].as_str().is_none_or(|role|role=="default")&&entry["thinkingLevel"].is_string()
}

pub fn configuration(session: &Session) -> (Value, String) {
    configuration_on(&session.active_entries())
}

#[derive(Clone, Copy, Default)]
pub(super) struct Configuration<'a> {
    pub model: Option<(&'a Value,&'a Value)>,
    pub thinking: Option<&'a str>,
    explicit_default: bool,
}

impl<'a> Configuration<'a> {
    pub fn observe(&mut self,entry: &'a Value) {
        match entry["type"].as_str() {
            Some("model_change") if entry["role"].as_str().is_none_or(|role|role=="default") => {
                self.model = Some((&entry["provider"],&entry["modelId"]));
                self.explicit_default = true;
                if let Some(level)=entry["thinkingLevel"].as_str(){self.thinking=Some(level);}
            }
            Some("thinking_level_change") => {
                self.thinking = entry["thinkingLevel"].as_str();
            }
            Some("message")
                if !self.explicit_default && entry["message"]["role"] == "assistant"
                    && entry["message"]["provider"].is_string()
                    && entry["message"]["model"].is_string() =>
            {
                self.model=Some((&entry["message"]["provider"],&entry["message"]["model"]));
            }
            _ => {}
        }
    }
}

pub(super) fn configuration_on(entries: &[&Value]) -> (Value, String) {
    let mut current=Configuration::default();
    for entry in entries { current.observe(entry); }
    let model=current.model.map_or(Value::Null,|(provider,id)|json!({"provider":provider,"id":id}));
    (model,current.thinking.unwrap_or("off").into())
}

pub fn stats(session: &Session) -> Value {
    let messages: Vec<_> = session
        .entries()
        .iter()
        .filter(|entry| entry["type"] == "message")
        .map(|entry| &entry["message"])
        .collect();
    let role_count = |role: &str| {
        messages
            .iter()
            .filter(|message| message["role"] == role)
            .count()
    };
    let mut result=super::usage::archive_totals(session.entries());
    let fields=json!({"sessionId":session.header["id"], "sessionFile":session.path,
        "userMessages":role_count("user"), "assistantMessages":role_count("assistant"),
        "toolResults":role_count("toolResult"), "totalMessages":messages.len(),
        "toolCalls":messages.iter().filter(|message| message["role"]=="assistant")
            .flat_map(|message| message["content"].as_array().into_iter().flatten()).filter(|block| block["type"]=="toolCall").count()});
    result.as_object_mut().unwrap().extend(fields.as_object().unwrap().clone());
    result
}

pub fn tree(session: &Session) -> Value {
    let mut labels = HashMap::new();
    for entry in session
        .entries()
        .iter()
        .filter(|entry| entry["type"] == "label")
    {
        if let Some(target) = entry["targetId"].as_str() {
            if let Some(label) = entry["label"].as_str().filter(|label| !label.is_empty()) {
                labels.insert(target, label);
            } else {
                labels.remove(target);
            }
        }
    }
    let mut nodes = Vec::with_capacity(session.entries().len());
    for entry in session.entries() {
        let id = entry["id"].as_str().expect("validated entry id");
        let mut node = json!({"entry":entry});
        if let Some(label) = labels.get(id) {
            node["label"] = json!(label);
        }
        nodes.push(node);
    }
    json!({"format":"flat-v1", "tree":nodes, "leafId":session.leaf_id()})
}
