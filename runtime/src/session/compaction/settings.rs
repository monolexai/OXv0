use super::Settings;
use serde_json::Value;

pub fn resolve(saved: &Value, model: Option<&Value>, current: &Settings) -> Result<Settings, String> {
    let Some(raw) = saved.get("compaction") else { return Ok(current.clone()); };
    let Some(config) = raw.as_object() else { return Ok(current.clone()); };
    let mut result = Settings { enabled: current.enabled, chosen: current.chosen, ..Default::default() };
    let overrides = config.get("modelOverrides").and_then(Value::as_object);
    let key = model.and_then(|model| Some(format!("{}/{}", model["provider"].as_str()?, model["id"].as_str()?)));
    let selected = key.as_ref().and_then(|key| overrides.and_then(|map| map.get(key))).and_then(Value::as_object);
    let ordinary_reserve = reserve(config.get("reserveTokens"));
    let ordinary_keep = keep(config.get("keepRecentTokens"));
    result.reserve_tokens = reserve(selected.and_then(|map| map.get("reserveTokens")))
        .or(ordinary_reserve).unwrap_or(result.reserve_tokens);
    result.keep_recent_tokens = keep(selected.and_then(|map| map.get("keepRecentTokens")))
        .or(ordinary_keep).unwrap_or(result.keep_recent_tokens);
    combined(&result)?;
    Ok(result)
}

fn reserve(value: Option<&Value>) -> Option<u32> {
    value.and_then(|value| value.as_u64().and_then(|n| u32::try_from(n).ok()))
}

fn keep(value: Option<&Value>) -> Option<u64> {
    value.and_then(Value::as_u64)
}

fn combined(settings: &Settings) -> Result<u64, String> {
    settings.keep_recent_tokens.checked_add(u64::from(settings.reserve_tokens))
        .ok_or_else(|| "compaction reserve and retained token budgets overflow".into())
}

pub fn active(settings: &Settings, model: Option<&Value>) -> bool {
    settings.enabled && combined(settings).is_ok_and(|budgets|
        model.and_then(|model| model["contextWindow"].as_u64()).is_some_and(|window| window > budgets))
}
