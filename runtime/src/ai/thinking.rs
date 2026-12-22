use serde_json::Value;

pub fn levels(model: Option<&Value>) -> Vec<&'static str> {
    if let Some(levels) = model.and_then(|model| model["thinkingLevels"].as_array()) {
        return levels.iter().filter_map(|value| known_level(value.as_str()?)).collect();
    }
    let Some(model) = model else { return vec![]; };
    super::model_registry::builtin().into_iter()
        .find(|entry| model["provider"] == entry.provider && model["id"] == entry.id)
        .map(|entry| entry.thinking_levels.iter().filter_map(|level| known_level(level)).collect())
        .unwrap_or_else(|| vec!["off"])
}

pub fn default_level(model: Option<&Value>) -> &'static str {
    if let Some(level) = model.and_then(|model| model["defaultThinking"].as_str()).and_then(known_level) {
        if levels(model).contains(&level) { return level; }
    }
    if levels(model).contains(&"off") { "off" } else if model.is_some() { "high" } else { "off" }
}

fn known_level(value: &str) -> Option<&'static str> {
    ["default", "off", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"].into_iter().find(|level| *level == value)
}

pub fn validate(model: Option<&Value>, level: &str) -> Result<(), String> {
    if levels(model).contains(&level) { Ok(()) }
    else { Err(format!("configured adapter does not support thinking level {level}")) }
}
