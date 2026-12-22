use serde_json::Value;

use ox_wire::usage::totals as aggregate;

pub fn totals(messages:&[&Value])->Value {
    aggregate(messages.iter().filter(|message|message["role"]=="assistant").map(|message|(&message["usage"],true)))
}

pub fn archive_totals(entries: &[Value]) -> Value {
    aggregate(entries.iter().filter_map(|entry| match entry["type"].as_str() {
        Some("usage" | "compaction" | "branch_summary" | "handoff") => Some((&entry["usage"], false)),
        Some("message") if entry["message"]["role"] == "assistant" => Some((&entry["message"]["usage"], true)),
        Some("message") if entry["message"]["role"] == "toolResult" && entry["message"].get("usage").is_some_and(|usage| !usage.is_null()) => Some((&entry["message"]["usage"], true)),
        _ => None,
    }))
}
