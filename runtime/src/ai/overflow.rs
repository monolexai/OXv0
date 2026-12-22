pub use ox_ai::overflow::{is_context_error, raw_context_error, MARKER};

pub fn recoverable_length(message: &serde_json::Value, model: &serde_json::Value) -> bool {
    if message["stopReason"] != "length"
        || model["provider"].as_str().is_none() || model["id"].as_str().is_none()
        || message["provider"] != model["provider"] || message["model"] != model["id"] {
        return false;
    }
    let Some(output) = message.pointer("/usage/output").and_then(serde_json::Value::as_u64) else {
        return false;
    };
    if model["maxTokens"].as_u64().is_some_and(|limit| limit > 0 && output < limit) {
        return true;
    }
    let (Some(window), Some(input), Some(cached)) = (
        model["contextWindow"].as_u64().filter(|window| *window > 0),
        message.pointer("/usage/input").and_then(serde_json::Value::as_u64),
        message.pointer("/usage/cacheRead").and_then(serde_json::Value::as_u64),
    ) else { return false; };
    output == 0 && (u128::from(input) + u128::from(cached)) * 100 >= u128::from(window) * 99
}

pub fn completed_context_overflow(message: &serde_json::Value, model: &serde_json::Value) -> bool {
    if message["stopReason"] != "stop"
        || message["provider"] != model["provider"]
        || message["model"] != model["id"]
    {
        return false;
    }
    let Some(window) = model["contextWindow"].as_u64().filter(|window| *window > 0) else {
        return false;
    };
    let (Some(input), Some(cached)) = (
        message.pointer("/usage/input").and_then(serde_json::Value::as_u64),
        message.pointer("/usage/cacheRead").and_then(serde_json::Value::as_u64),
    ) else {
        return false;
    };
    u128::from(input) + u128::from(cached) > u128::from(window)
}

