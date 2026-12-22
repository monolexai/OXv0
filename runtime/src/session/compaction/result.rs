use super::Preparation;
use crate::ai::summary::Summary;
use serde_json::{json, Value};

pub fn assemble(preparation: &Preparation, summaries: &[Summary]) -> Result<Value, String> {
    let split = preparation.is_split_turn && !preparation.turn_prefix_messages.is_empty();
    let history = !split || !preparation.messages_to_summarize.is_empty();
    if summaries.len() != usize::from(split) + usize::from(history) {
        return Err("incomplete compaction summaries".into());
    }
    let mut text = if split {
        let previous = if history {
            &summaries[0].text
        } else {
            preparation
                .previous_summary
                .as_deref()
                .filter(|text| !text.is_empty())
                .unwrap_or("No prior history.")
        };
        format!(
            "{previous}\n\n---\n\n**Turn Context (split turn):**\n\n{}",
            summaries.last().unwrap().text
        )
    } else {
        summaries[0].text.clone()
    };
    text.push_str(&preparation.details.suffix());
    if text.len() > 1024 * 1024 {
        return Err("compaction summary exceeds 1 MiB".into());
    }
    let mut result = json!({"summary":text,"firstKeptEntryId":preparation.first_kept_entry_id,
        "tokensBefore":preparation.tokens_before,"details":preparation.details});
    if let Some(checkpoint) = &preparation.system_message {
        result["systemMessage"] = checkpoint.clone();
    }
    if let Ok(Some(usage)) = combine_usage(summaries) {
        result["usage"] = usage;
    }
    if result.to_string().len() > 4 * 1024 * 1024 {
        return Err("compaction result exceeds 4 MiB".into());
    }
    Ok(result)
}

fn combine_usage(summaries: &[Summary]) -> Result<Option<Value>, String> {
    if summaries.len() == 1 {
        return Ok(summaries[0].usage.clone());
    }
    if summaries.iter().any(|summary| summary.usage.is_none()) {
        return Ok(None);
    }
    let mut result = json!({"cost":null,"costAvailable":false});
    for key in [
        "input",
        "output",
        "cacheRead",
        "cacheWrite",
        "totalTokens",
        "cacheWrite1h",
        "reasoning",
    ] {
        if matches!(key, "cacheWrite1h" | "reasoning")
            && summaries
                .iter()
                .all(|summary| summary.usage.as_ref().unwrap().get(key).is_none())
        {
            continue;
        }
        let mut total = Some(0u64);
        for summary in summaries {
            let value = match summary.usage.as_ref().unwrap().get(key) {
                None if matches!(key, "cacheWrite1h" | "reasoning") => Some(0),
                None | Some(Value::Null) => None,
                Some(value) => Some(value.as_u64().ok_or("invalid summary usage count")?),
            };
            total = match (total, value) {
                (Some(a), Some(b)) => Some(a.checked_add(b).ok_or("summary usage count overflow")?),
                _ => None,
            };
        }
        result[key] = json!(total);
    }
    if summaries.iter().all(|summary| {
        summary.usage.as_ref().unwrap()["cost"].is_object()
            && summary.usage.as_ref().unwrap()["costAvailable"] != false
    }) {
        let mut cost = json!({});
        for key in ["input", "output", "cacheRead", "cacheWrite", "total"] {
            let mut total = 0.0;
            for summary in summaries {
                let value = summary.usage.as_ref().unwrap()["cost"][key]
                    .as_f64()
                    .filter(|value| value.is_finite() && *value >= 0.0)
                    .ok_or("invalid summary cost")?;
                total += value;
            }
            if !total.is_finite() {
                return Err("summary cost overflow".into());
            }
            cost[key] = json!(total);
        }
        result["cost"] = cost;
        result["costAvailable"] = json!(true);
    }
    Ok(Some(result))
}
