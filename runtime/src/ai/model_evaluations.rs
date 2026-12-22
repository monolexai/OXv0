use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;

#[derive(Deserialize, Serialize)]
pub(crate) struct Evaluation {
    pub provider: String,
    pub model: String,
    benchmark: String,
    score: f64,
    unit: String,
    source: String,
}

pub(crate) fn load(agent_dir: &Path) -> Vec<Evaluation> {
    crate::resources::read(&agent_dir.join("model-evaluations.json"))
        .ok()
        .flatten()
        .and_then(|text| serde_json::from_str::<Vec<Value>>(&text).ok())
        .unwrap_or_default()
        .into_iter()
        .filter_map(|row| serde_json::from_value(row).ok())
        .collect()
}
