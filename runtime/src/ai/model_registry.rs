pub use ox_ai::model_store::{Model, Registry, apply_custom, read_catalog};

pub fn builtin() -> Vec<Model> { ox_ai::model_store::curated() }

pub fn all() -> Result<Vec<Model>, String> {
    let cwd = std::env::current_dir().map_err(|error| error.to_string())?;
    Ok(snapshot_in(&crate::resources::Config::from_env(&cwd)?).models)
}

pub fn snapshot_in(config: &crate::resources::Config) -> Registry {
    let mut registry = ox_ai::model_store::compose(&config.agent_dir);
    registry.diagnostics.splice(0..0, std::mem::take(&mut registry.unread));
    registry
}

pub fn passive_snapshot_in(config: &crate::resources::Config) -> Result<serde_json::Value, String> {
    let registry = snapshot_in(config);
    let total = registry.models.len();
    let mut rows = Vec::new();
    let mut bytes = 0usize;
    for model in registry.models {
        let row = serde_json::json!({"provider":model.provider,"id":model.id,"name":model.name,
            "thinkingLevels":model.thinking_levels,"defaultThinking":model.default_thinking,
            "catalogUnverified":model.catalog_unverified});
        let size = serde_json::to_vec(&row).map_err(|_| "model metadata encoding failed")?.len();
        if rows.len() >= 2048 || bytes.saturating_add(size) > 768 * 1024 { continue; }
        bytes += size;
        rows.push(row);
    }
    let shown = rows.len();
    let auth_context = ox_auth::auth_store_context().ok()
        .and_then(|context| serde_json::to_value(context).ok()).unwrap_or(serde_json::Value::Null);
    Ok(serde_json::json!({"schema":"ox.passive-model-catalog.v1",
        "scope":{"agentDir":config.agent_dir,"authContext":auth_context},
        "models":rows,"complete":false,
        "source":{"kind":"nativeStoreMetadata","knownRows":total,"shownRows":shown,
            "rowLimit":2048,"byteBudget":768*1024,"diagnosticCount":registry.diagnostics.len(),
            "meaning":"Composed metadata only; no live account, current model or saved default claim"}}))
}

