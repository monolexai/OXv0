use super::tree::Session;
use crate::Result;
use serde_json::{json, Value};
use std::{
    collections::{HashMap, HashSet},
    path::Path,
};

pub fn text(content: &Value) -> String {
    if let Some(text) = content.as_str() {
        return text.into();
    }
    content
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|block| {
            (block["type"] == "text")
                .then(|| block["text"].as_str())
                .flatten()
        })
        .collect::<Vec<_>>()
        .join("")
}

pub fn messages(session: &Session) -> Value {
    let mut history = HashMap::<&str,super::view::Configuration>::new();
    let mut messages = Vec::new();
    for entry in session.entries() {
        let mut state=entry["parentId"].as_str().and_then(|id|history.get(id)).copied().unwrap_or_default();
        state.observe(entry);
        if let Some(id)=entry["id"].as_str(){history.insert(id,state);}
        if entry["type"]!="message" || entry["message"]["role"]!="user" {continue;}
        let text=text(&entry["message"]["content"]);
        if text.is_empty(){continue;}
        let mut choice=json!({"entryId":entry["id"],"text":text});
        if let Some((provider,model))=state.model {
            choice["modelSelection"]=json!({"provider":provider,"model":model,"thinking":state.thinking});
        }
        messages.push(choice);
    }
    json!({"messages":messages})
}

pub fn create(
    session: &Session,
    entry_id: Option<&str>,
    cwd: &Path,
    share_cache: bool,
    current_model: Option<&Value>,
    basis: Option<Value>,
) -> Result<(Session, Option<String>)> {
    let (leaf, draft) = if let Some(id) = entry_id {
        let entry = session
            .entries()
            .iter()
            .find(|entry| entry["id"] == id)
            .ok_or("invalid entry ID for forking")?;
        (
            entry["parentId"].as_str(),
            Some(text(&entry["message"]["content"])),
        )
    } else {
        (session.leaf_id(), None)
    };
    let path_entries = session.entries_to(leaf)?;
    let route = if share_cache {
        let (recorded, _) = super::view::configuration_on(&path_entries);
        let selected = if entry_id.is_some() && !recorded.is_null() { &recorded } else { current_model.unwrap_or(&recorded) };
        let binding = path_entries.iter().rev().find_map(|entry| {
            serde_json::from_value(entry.pointer("/message/cacheRouting/binding")?.clone()).ok()
        });
        let dispatched = binding.as_ref().or_else(|| session.last_cache_route.as_ref().filter(|_| leaf == session.leaf_id()));
        selected["provider"].as_str().zip(selected["id"].as_str()).and_then(|(provider, model)|
            ox_ai::prompt_cache::InheritedCacheRoute::capture_at(&session.header, provider, model, dispatched))
    } else { None };
    let mut records = Vec::new();
    let mut parent = Value::Null;
    let mut retained = HashSet::new();
    for entry in path_entries {
        if entry["type"] == "label" {
            continue;
        }
        let mut entry = entry.clone();
        entry["parentId"] = parent;
        parent = entry["id"].clone();
        retained.insert(entry["id"].as_str().unwrap().to_owned());
        records.push(entry);
    }
    let mut order = Vec::new();
    let mut labels: HashMap<String, (usize, String, Value)> = HashMap::new();
    for entry in session
        .entries()
        .iter()
        .filter(|entry| entry["type"] == "label")
    {
        let Some(target) = entry["targetId"].as_str() else {
            continue;
        };
        let Some(label) = entry["label"].as_str().filter(|text| !text.is_empty()) else {
            labels.remove(target);
            continue;
        };
        let index = match labels.get(target) {
            Some((index, _, _)) => *index,
            None => {
                order.push(target.to_owned());
                order.len() - 1
            }
        };
        labels.insert(
            target.to_owned(),
            (index, label.to_owned(), entry["timestamp"].clone()),
        );
    }
    for (index, target) in order.into_iter().enumerate() {
        if !retained.contains(&target) {
            continue;
        }
        let Some((current, label, timestamp)) = labels.get(&target) else {
            continue;
        };
        if *current != index {
            continue;
        }
        let id = uuid::Uuid::new_v4().to_string();
        records.push(json!({"type":"label","id":id,"parentId":parent,"targetId":target,"label":label,"timestamp":timestamp}));
        parent = json!(id);
    }
    let path = session
        .path
        .parent()
        .ok_or("session directory missing")?
        .join(format!(
            "{}_{}.jsonl",
            chrono::Utc::now().format("%Y-%m-%dT%H-%M-%S%.3fZ"),
            uuid::Uuid::new_v4(),
        ));
    let basis = basis.filter(|_| route.is_some());
    Session::publish_entries(session, &path, cwd, &records, route.as_ref(), basis).map(|session| (session, draft))
}
