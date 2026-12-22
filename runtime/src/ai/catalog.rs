use super::client::{Client, Request, StreamTask};
use super::config::Config;
use super::stream::StreamEvent;
use serde_json::Value;
use tokio::sync::mpsc;
use std::sync::Arc;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Inputs {
    pub resources: crate::resources::Config,
    pub display_path: std::path::PathBuf,
    pub registry: Vec<super::model_registry::Model>,
    pub saved: Value,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostics: Vec<String>,
}

impl Inputs {
    pub fn capture(cwd: &std::path::Path) -> Result<Self, String> {
        let (resources, display_path) = crate::resources::Config::child_paths(cwd)?;
        let loaded = super::model_registry::snapshot_in(&resources);
        let saved = crate::preferences::visible(&crate::preferences::load_in(&resources, &display_path));
        Ok(Self { resources, display_path, registry: loaded.models, saved, diagnostics: loaded.diagnostics })
    }
}

fn warning_facts(models: &[super::model_registry::Model]) -> Vec<Value> {
    let mut facts: Vec<Value> = Vec::new();
    for model in models.iter().filter(|model|model.catalog_unverified) {
        let fact = serde_json::json!({"provider":model.provider,"reason":"catalog_unverified",
            "fix":format!("ox-runtime models-refresh {}",model.provider)});
        if !facts.contains(&fact) {facts.push(fact);}
    }
    facts
}

#[derive(Default)]
pub struct Snapshot {
    models: Vec<Value>,
    generation: u64,
    error: Option<String>,
    warnings: Vec<String>,
    warning_facts: Vec<Value>,
}

impl Snapshot {
    pub fn reload(&mut self) {
        let config = std::env::current_dir().map_err(|error| error.to_string())
            .and_then(|cwd| crate::resources::Config::from_env(&cwd));
        match config {
            Ok(config) => self.reload_at(&config),
            Err(error) => self.accept(Err(error)),
        }
    }

    pub fn reload_at(&mut self, config: &crate::resources::Config) {
        let registry = super::model_registry::snapshot_in(config);
        self.warning_facts = warning_facts(&registry.models);
        let (models, mut warnings) = available_with_diagnostics(&registry.models);
        warnings.extend(registry.diagnostics);
        self.warnings = warnings;
        self.accept(Ok(models));
    }
    pub fn reload_in(&mut self, inputs: &Inputs) {
        self.warning_facts = warning_facts(&inputs.registry);
        let (models, mut warnings) = available_with_diagnostics(&inputs.registry);
        warnings.extend(inputs.diagnostics.iter().cloned());
        self.warnings = warnings;
        self.accept(Ok(models));
    }

    fn accept(&mut self, result: Result<Vec<Value>, String>) {
        match result {
            Ok(models) => {
                self.models = models;
                self.generation = self.generation.saturating_add(1);
                self.error = None;
            }
            Err(error) => {
                self.error = Some(error);
                let previous = self.models.len();
                self.models.retain(still_current);
                if self.models.len() != previous {
                    self.generation = self.generation.saturating_add(1);
                    self.warnings.push("stale authenticated model entries removed from the last-good catalog".into());
                }
            }
        }
    }

    pub fn value(&self) -> Value {
        serde_json::json!({"models":self.models,"catalogError":self.error,"catalogWarnings":self.warnings,
            "catalogWarningFacts":self.warning_facts,"catalogGeneration":self.generation})
    }
}

fn still_current(model: &Value) -> bool {
    let Some(scope) = model.get("catalogScope") else { return true };
    let Ok(scope) = serde_json::from_value::<super::model_cache::Scope>(scope.clone()) else { return false };
    ox_ai::model_store::available::still_current(&scope)
}

pub fn supports_provider(id: &str) -> bool {
    super::auth::route(if id == "openai-codex-device" { "openai-codex" } else { id }, "")
        .is_ok_and(|(_, api)| super::config::Api::of(api).is_ok())
}

pub fn available() -> Vec<Value> {
    let models = super::model_registry::all().unwrap_or_else(|_| super::model_registry::builtin());
    available_from(&models)
}

fn available_from(models: &[super::model_registry::Model]) -> Vec<Value> {
    available_with_diagnostics(models).0
}

fn available_with_diagnostics(models: &[super::model_registry::Model]) -> (Vec<Value>, Vec<String>) {
    let (rows, mut warnings) = ox_ai::model_store::available::available(models);
    warnings.extend(ox_ai::model_store::available::stale(&rows));
    let available = rows.into_iter().filter_map(|model| {
        let provider = model.provider.clone();
        let shared = Config::stored_provider(&model.provider, &model.id).and_then(|mut config| {
            config.model_metadata = Some(model);
            super::shared::Shared::new(config)
        });
        if shared.is_err() {
            let warning = format!("{provider} rows have no OXv0 request adapter; hidden");
            if !warnings.contains(&warning) { warnings.push(warning); }
        }
        let mut row = shared.ok()?.model()?;
        row["company"] = serde_json::json!(ox_auth::stored_label(&provider));
        Some(row)
    }).collect();
    (available, warnings)
}

#[derive(Default)]
pub struct Selectable { client: Option<super::shared::Shared>, inputs: Option<Arc<Inputs>> }

struct UnavailableSelection {
    source: Box<dyn Client>,
    provider: String,
    id: String,
    reason: String,
}
impl Client for UnavailableSelection {
    fn selectable(&self) -> bool { true }
    fn clear_selection(&self) -> Box<dyn Client> { self.source.clear_selection() }
    fn select(&self, provider:&str,id:&str)->Result<Box<dyn Client>,String> { self.source.select(provider,id) }
    fn restore_selection(&self,provider:&str,id:&str)->Result<Box<dyn Client>,String> { self.source.restore_selection(provider,id) }
    fn model(&self) -> Option<Value> {
        Some(serde_json::json!({"provider":self.provider,"id":self.id,
            "available":false,"unavailableReason":self.reason}))
    }
    fn stream(&self, _:Request, _:mpsc::Sender<StreamEvent>)->StreamTask {
        let error = format!("Selected model {}/{} is unavailable: {}. Refresh the catalog or select another model with /model.",
            self.provider,self.id,self.reason);
        Box::pin(async move {Err(error)})
    }
}

pub fn initial() -> Result<Box<dyn Client>, String> {
    let cwd = std::env::current_dir().map_err(|error| error.to_string())?;
    let config = crate::resources::Config::from_env(&cwd)?;
    initial_from(&config.agent_dir, &super::model_registry::snapshot_in(&config).models, &crate::preferences::load(&config), None)
}

pub fn initial_in(inputs: Arc<Inputs>) -> Result<Box<dyn Client>, String> {
    initial_from(&inputs.resources.agent_dir, &inputs.registry, &inputs.saved, Some(inputs.clone()))
}

fn initial_from(agent_dir: &std::path::Path, registry:&[super::model_registry::Model], saved: &Value, inputs: Option<Arc<Inputs>>) -> Result<Box<dyn Client>, String> {
    let models = available_from(registry);
    if let (Some(provider), Some(id)) = (saved["defaultProvider"].as_str(), saved["defaultModel"].as_str()) {
        if inputs.is_none() {
            if let Some(metadata) = registry.iter().find(|model| model.provider == provider && model.id == id && model.catalog_unverified) {
                return described_selection(metadata, inputs);
            }
        }
        let selected = select_from_in(registry, provider, id, inputs.clone());
        return if inputs.is_some() { selected } else {
            Ok(selected.unwrap_or_else(|reason| Box::new(UnavailableSelection {
                source:Box::new(Selectable::default()),provider:provider.into(),id:id.into(),reason,
            })))
        };
    }
    let used = super::recent_models::used_last(agent_dir, |provider, id| models.iter().any(|model| model["provider"] == provider && model["id"] == id));
    let first = models.first().map(|first| {
        let chosen = models.iter().find(|model| model["provider"] == first["provider"] && model["default"] == true).unwrap_or(first);
        (chosen["provider"].as_str().unwrap().to_owned(), chosen["id"].as_str().unwrap().to_owned())
    });
    for (provider, id) in used.into_iter().chain(first) {
        if let Ok(selected) = select_from_in(registry, &provider, &id, inputs.clone()) { return Ok(selected); }
    }
    Ok(Box::new(Selectable { client: None, inputs }))
}

impl Client for Selectable {
    fn shared_client(&self) -> Option<Arc<dyn Client>> { self.client.as_ref().and_then(Client::shared_client) }
    fn selectable(&self) -> bool { true }
    fn clear_selection(&self) -> Box<dyn Client> {
        Box::new(Self { client: None, inputs: self.inputs.clone() })
    }
    fn binding(&self) -> Option<Value> { self.client.as_ref().and_then(Client::binding) }
    fn select(&self, provider: &str, id: &str) -> Result<Box<dyn Client>, String> {
        if let Some(inputs) = &self.inputs {
            return select_from_in(&inputs.registry, provider, id, Some(inputs.clone()));
        }
        let models = super::model_registry::all()?;
        select_from(&models, provider, id)
    }
    fn restore_selection(&self, provider: &str, id: &str) -> Result<Box<dyn Client>, String> {
        let models = match &self.inputs {
            Some(inputs) => inputs.registry.clone(),
            None => super::model_registry::all()?,
        };
        if let Some(metadata) = models.iter().find(|model| model.provider == provider && model.id == id && model.catalog_unverified) {
            return described_selection(metadata, self.inputs.clone());
        }
        select_from_in(&models, provider, id, self.inputs.clone())
    }
    fn model(&self) -> Option<Value> { self.client.as_ref().and_then(Client::model) }
    fn stream(&self, request: Request, output: mpsc::Sender<StreamEvent>) -> StreamTask {
        match &self.client {
            Some(client) => client.stream(request, output),
            None => Box::pin(async { Err("No model is chosen yet. Sign in with /login, then choose one with /model".into()) }),
        }
    }
}

fn described_selection(metadata: &super::model_registry::Model, inputs: Option<Arc<Inputs>>) -> Result<Box<dyn Client>, String> {
    let mut config = Config::stored_provider(&metadata.provider, &metadata.id)?;
    config.model_metadata = Some(metadata.clone());
    Ok(Box::new(Selectable { client: Some(super::shared::Shared::new(config)?), inputs }))
}

fn select_from(models: &[super::model_registry::Model], provider: &str, id: &str) -> Result<Box<dyn Client>, String> {
    select_from_in(models, provider, id, None)
}

fn select_from_in(models: &[super::model_registry::Model], provider: &str, id: &str, inputs: Option<Arc<Inputs>>) -> Result<Box<dyn Client>, String> {
    let mut config = Config::stored_provider(provider, id)?;
    config.pin_model_metadata_from(models);
    let client = super::shared::Shared::new(config)?;
    Ok(Box::new(Selectable { client: Some(client), inputs }))
}

pub fn prepare_selection_in(inputs: Arc<Inputs>, provider: &str, id: &str) -> Result<Box<dyn Client>, String> {
    select_from_in(&inputs.registry, provider, id, Some(inputs.clone()))
}

pub fn prepare_next_in(inputs: Arc<Inputs>, current: Option<&Value>) -> Result<Box<dyn Client>, String> {
    let models = available_from(&inputs.registry);
    if models.is_empty() { return Err("no authenticated model available".into()); }
    let index = models.iter().position(|model| current.is_some_and(|current|
        current["provider"] == model["provider"] && current["id"] == model["id"]))
        .map_or(0, |index| (index + 1) % models.len());
    let model = &models[index];
    prepare_selection_in(inputs, model["provider"].as_str().ok_or("invalid model provider")?, model["id"].as_str().ok_or("invalid model ID")?)
}

pub fn prepare_selection(provider: &str, id: &str) -> Result<Box<dyn Client>, String> {
    select_from(&super::model_registry::all()?, provider, id)
}

pub(crate) fn reselect_configured(config: &Config, resources: &crate::resources::Config,
    provider: &str, id: &str) -> Result<Box<dyn Client>, String> {
    if config.auth_provider.as_deref() != Some(provider) || config.provider != provider || config.model != id {
        return Err("model is not in the configured provider catalog".into());
    }
    let registry = super::model_registry::snapshot_in(resources);
    let _admitted = select_from(&registry.models, provider, id)?;
    let mut configured = config.clone();
    configured.pin_model_metadata_from(&registry.models);
    Ok(Box::new(super::shared::Shared::new(configured)?))
}

pub fn prepare_next(current: Option<&Value>) -> Result<Box<dyn Client>, String> {
    let registry = super::model_registry::all()?;
    let models = available_from(&registry);
    if models.is_empty() { return Err("no authenticated model available".into()); }
    let index = models.iter().position(|model| current.is_some_and(|current|
        current["provider"] == model["provider"] && current["id"] == model["id"]))
        .map_or(0, |index| (index + 1) % models.len());
    let model = &models[index];
    select_from(&registry, model["provider"].as_str().ok_or("invalid model provider")?,
        model["id"].as_str().ok_or("invalid model ID")?)
}

pub fn restore(client: &mut Box<dyn Client>, session: &crate::session::tree::Session) {
    restore_changed(client, session, false);
}

pub fn restore_changed(client: &mut Box<dyn Client>, session: &crate::session::tree::Session, metadata_changed: bool) {
    if !client.selectable() { return; }
    let (model, _) = crate::session::view::configuration(session);
    if let (Some(provider), Some(id)) = (model["provider"].as_str(), model["id"].as_str()) {
        if !metadata_changed && client.model().is_some_and(|current| current["provider"] == provider && current["id"] == id) { return; }
        match client.restore_selection(provider, id) {
            Ok(selected) => *client = selected,
            Err(_) if client.model().is_some_and(|current| current["provider"] == provider && current["id"] == id) => {}
            Err(reason) => {
                let source = std::mem::replace(client, Box::new(Selectable::default()));
                *client = Box::new(UnavailableSelection { source, provider:provider.into(), id:id.into(), reason });
            }
        }
    }
}

