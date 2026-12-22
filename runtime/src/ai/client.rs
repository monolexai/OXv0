use super::stream::StreamEvent;
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use tokio::sync::mpsc;

pub type StreamTask = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum CacheMode {
    #[default]
    Default,
    Disabled,
}

#[derive(Clone, Default)]
pub struct Request {
    pub session_id: Option<String>,
    pub inherited_cache: Option<ox_ai::prompt_cache::InheritedCacheRoute>,
    pub auth_policy: super::auth_policy::AccountPolicy,
    pub auth_dispatch: super::auth_policy::DispatchPolicy,
    pub http: super::http_settings::HttpSettings,
    pub messages: Vec<Value>,
    pub tools: Vec<Value>,
    pub max_output_tokens: Option<u32>,
    pub cache_mode: CacheMode,
    pub thinking: Option<String>,
    pub websocket: bool,
}

pub trait Client: Send + Sync + 'static {
    fn shared_client(&self) -> Option<std::sync::Arc<dyn Client>> { None }
    fn selectable(&self) -> bool { false }
    fn configured_selection(&self) -> Option<super::config::Config> { None }
    fn clear_selection(&self) -> Box<dyn Client> { Box::new(super::catalog::Selectable::default()) }
    fn binding(&self) -> Option<Value> { self.model() }
    fn select(&self, _provider: &str, _id: &str) -> Result<Box<dyn Client>, String> {
        Err("model is not in the configured provider catalog".into())
    }
    fn restore_selection(&self, provider: &str, id: &str) -> Result<Box<dyn Client>, String> {
        self.select(provider, id)
    }
    fn stream(&self, request: Request, output: mpsc::Sender<StreamEvent>) -> StreamTask;
    fn model(&self) -> Option<Value> {
        None
    }
}

impl<T: Client + ?Sized> Client for Box<T> {
    fn shared_client(&self) -> Option<std::sync::Arc<dyn Client>> { (**self).shared_client() }
    fn selectable(&self) -> bool { (**self).selectable() }
    fn configured_selection(&self) -> Option<super::config::Config> { (**self).configured_selection() }
    fn clear_selection(&self) -> Box<dyn Client> { (**self).clear_selection() }
    fn binding(&self) -> Option<Value> { (**self).binding() }
    fn select(&self, provider: &str, id: &str) -> Result<Box<dyn Client>, String> {
        (**self).select(provider, id)
    }
    fn restore_selection(&self, provider: &str, id: &str) -> Result<Box<dyn Client>, String> {
        (**self).restore_selection(provider, id)
    }
    fn stream(&self, request: Request, output: mpsc::Sender<StreamEvent>) -> StreamTask {
        (**self).stream(request, output)
    }
    fn model(&self) -> Option<Value> {
        (**self).model()
    }
}

pub fn configured() -> Result<Box<dyn Client>, String> {
    configured_with_catalog_policy(false)
}

pub fn configured_interactive() -> Result<Box<dyn Client>, String> {
    configured_with_catalog_policy(true)
}

fn configured_with_catalog_policy(recover_catalog: bool) -> Result<Box<dyn Client>, String> {
    let mut config = super::config::Config::from_env()?;
    if let Some(config) = config.as_mut() {
        if let Err(error) = config.pin_model_metadata() {
            if !recover_catalog { return Err(error); }
            eprintln!("Model catalog unavailable; session remains available: {error}");
            return Ok(Box::new(super::catalog::Selectable::default()));
        }
    }
    if config.is_none() { return super::catalog::initial(); }
    Ok(Box::new(super::shared::Shared::new(config.unwrap())?))
}

pub fn configured_in(inputs: std::sync::Arc<super::catalog::Inputs>) -> Result<Box<dyn Client>, String> {
    configured_for(inputs, None)
}

pub fn configured_for(inputs: std::sync::Arc<super::catalog::Inputs>, selection: Option<(&str, &str)>) -> Result<Box<dyn Client>, String> {
    let mut config = super::config::Config::from_env()?;
    let Some(config) = config.as_mut() else {
        return match selection {
            Some((provider, id)) => super::catalog::prepare_selection_in(inputs, provider, id),
            None => super::catalog::initial_in(inputs),
        };
    };
    config.pin_model_metadata_from(&inputs.registry);
    Ok(Box::new(super::shared::Shared::new(config.clone())?))
}

