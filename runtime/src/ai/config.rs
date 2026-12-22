use reqwest::{
    header::{HeaderValue, AUTHORIZATION},
    Url,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Api {
    Completions,
    Responses,
    Anthropic,
    Native,
}

impl Api {
    pub(crate) fn suffix(self) -> &'static str {
        match self {
            Self::Completions => "/chat/completions",
            Self::Responses => "/responses",
            Self::Anthropic => "/messages",
            Self::Native => "",
        }
    }

    pub(crate) fn of(api: ox_ai::Api) -> Result<Self, String> {
        match api {
            ox_ai::Api::OpenaiCompletions | ox_ai::Api::MistralConversations | ox_ai::Api::OllamaChat => Ok(Self::Completions),
            ox_ai::Api::OpenaiResponses | ox_ai::Api::OpenaiCodexResponses | ox_ai::Api::AzureOpenaiResponses => Ok(Self::Responses),
            ox_ai::Api::AnthropicMessages => Ok(Self::Anthropic),
            ox_ai::Api::GoogleGenerativeAi | ox_ai::Api::GoogleVertex | ox_ai::Api::BedrockConverseStream => Ok(Self::Native),
            ox_ai::Api::OpenrouterImages => Err("UnsupportedModelRoute: image models do not hold a conversation".into()),
        }
    }
}

#[derive(Clone)]
pub struct Config {
    pub endpoint: Url,
    pub model: String,
    pub provider: String,
    pub api: Api,
    pub limits: super::limits::Limits,
    credential: Option<HeaderValue>,
    extra_headers: reqwest::header::HeaderMap,
    pub(crate) auth_provider: Option<String>,
    pub(crate) model_metadata: Option<super::model_registry::Model>,
    model_metadata_loaded: bool,
}

impl Config {
    pub(crate) fn stored_provider(provider: &str, model: &str) -> Result<Self, String> {
        let (base, api) = super::auth::route(provider, model)?;
        let base = if provider == "azure-openai-responses" { Self::azure_base()? } else { base };
        let mut config = Self::new(&base, model, None)?.with_api(Api::of(api)?);
        config.provider = provider.into();
        config.auth_provider = Some(provider.into());
        Ok(config)
    }
    pub fn new(base: &str, model: &str, key: Option<&str>) -> Result<Self, String> {
        if model.trim().is_empty() {
            return Err("OXV0_MODEL must not be empty".into());
        }
        let mut endpoint = Url::parse(base).map_err(|_| "invalid OXV0_BASE_URL")?;
        if !endpoint.username().is_empty()
            || endpoint.password().is_some()
            || endpoint.query().is_some()
            || endpoint.fragment().is_some()
        {
            return Err("provider base URL must not contain credentials, query or fragment".into());
        }
        let path = format!("{}/chat/completions", endpoint.path().trim_end_matches('/'));
        endpoint.set_path(&path);
        let credential = key
            .filter(|key| !key.is_empty())
            .map(|key| {
                let mut value =
                    HeaderValue::from_str(key).map_err(|_| "invalid provider credential")?;
                value.to_str().map_err(|_| "invalid provider credential")?;
                value.set_sensitive(true);
                Ok::<_, String>(value)
            })
            .transpose()?;
        Ok(Self {
            endpoint,
            model: model.into(),
            provider: "openai-compatible".into(),
            api: Api::Completions,
            limits: Default::default(),
            credential,
            extra_headers: Default::default(),
            auth_provider: None,
            model_metadata: None,
            model_metadata_loaded: false,
        })
    }

    pub fn from_env() -> Result<Option<Self>, String> {
        let read = |name| match std::env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(std::env::VarError::NotPresent) => Ok(None),
            Err(_) => Err(format!("{name} must be UTF-8")),
        };
        let mut base = read("OXV0_BASE_URL")?;
        let model = read("OXV0_MODEL")?;
        let key = read("OXV0_API_KEY")?;
        let mut api = read("OXV0_API")?;
        let provider = read("OXV0_PROVIDER")?;
        if provider.as_deref() == Some("azure-openai-responses") && key.is_some() {
            return Err("Azure requires its native auth owner; use AZURE_OPENAI_API_KEY or stored Azure credentials".into());
        }
        if provider.as_deref() == Some("openai-codex") && key.is_some() {
            return Err("Codex requires stored subscription login; OXV0_API_KEY is not supported".into());
        }
        if let Some(provider) = &provider {
            let (provider_base, provider_api) = super::auth::route(provider, model.as_deref().unwrap_or_default())?;
            let provider_api = provider_api.as_str();
            let provider_base = if provider == "azure-openai-responses" { Self::azure_base()? } else { provider_base };
            if base.as_deref().is_some_and(|base| base.trim_end_matches('/') != provider_base) {
                return Err("OXV0_PROVIDER cannot be combined with a different OXV0_BASE_URL; use explicit OXV0_API_KEY for custom endpoints".into());
            }
            if api.as_deref().is_some_and(|api| api != provider_api) {
                return Err("OXV0_API does not match the selected provider adapter".into());
            }
            base = Some(provider_base);
            api = Some(provider_api.into());
        }
        let context_window = read("OXV0_CONTEXT_WINDOW")?;
        let max_tokens = read("OXV0_MAX_TOKENS")?;
        if api.as_deref() == Some("openai-codex-responses") && provider.as_deref() != Some("openai-codex") {
            return Err("openai-codex-responses requires OXV0_PROVIDER=openai-codex".into());
        }
        if provider.as_deref() == Some("openai-codex") && max_tokens.is_some() {
            return Err("Codex does not support OXV0_MAX_TOKENS; local response byte limits still apply".into());
        }
        let limits =
            super::limits::Limits::parse(context_window.as_deref(), max_tokens.as_deref())?;
        let selected = match api.as_deref() {
            None | Some("openai-completions") => Api::Completions,
            Some("openai-responses" | "openai-codex-responses" | "azure-openai-responses") => Api::Responses,
            Some("anthropic-messages") => Api::Anthropic,
            Some(_) => return Err("unsupported OXV0_API".into()),
        };
        if api.as_deref() == Some("azure-openai-responses") && provider.as_deref() != Some("azure-openai-responses") {
            return Err("azure-openai-responses requires its named provider".into());
        }
        match (base, model) {
            (None, None) if key.is_none() && api.is_none() && limits == Default::default() => {
                Ok(None)
            }
            (Some(base), Some(model)) => {
                Self::new(&base, &model, key.as_deref()).map(|mut config| {
                    config.limits = limits;
                    config = config.with_api(selected);
                    if let Some(provider) = provider {
                        if key.is_none() { config.auth_provider = Some(provider.clone()); }
                        config.provider = provider;
                    }
                    Some(config)
                })
            }
            _ => Err("configure both OXV0_BASE_URL and OXV0_MODEL explicitly".into()),
        }
    }

    fn azure_base() -> Result<String, String> {
        let base = std::env::var("AZURE_OPENAI_ENDPOINT").map_err(|_| "AZURE_OPENAI_ENDPOINT must be configured as UTF-8")?;
        if base.trim().is_empty() { return Err("AZURE_OPENAI_ENDPOINT must not be empty".into()); }
        Ok(base.trim_end_matches('/').to_owned())
    }

    pub fn model_info(&self, api: &str) -> serde_json::Value {
        if let Some(metadata) = self.model_metadata.as_ref().filter(|entry| entry.provider == self.provider && entry.id == self.model) {
            return self.model_info_from(api, Some(metadata));
        }
        if self.model_metadata_loaded { return self.model_info_from(api, None); }
        let models = super::model_registry::all().unwrap_or_else(|_| super::model_registry::builtin());
        self.model_info_from(api, models.iter().find(|entry| entry.provider == self.provider && entry.id == self.model))
    }

    pub(crate) fn pin_model_metadata(&mut self) -> Result<(), String> {
        let models = super::model_registry::all()?;
        self.pin_model_metadata_from(&models);
        if self.provider == "openai-codex" && !models.iter().any(|entry| entry.provider == self.provider && entry.id == self.model) {
            let cwd = std::env::current_dir().map_err(|error| error.to_string())?;
            if ox_ai::model_store::refresh::fetch("openai-codex", &crate::resources::Config::from_env(&cwd)?.agent_dir).is_ok() {
                self.pin_model_metadata_from(&super::model_registry::all()?);
            }
        }
        Ok(())
    }

    pub(crate) fn pin_model_metadata_from(&mut self, models: &[super::model_registry::Model]) {
        self.model_metadata = models.iter().find(|entry| entry.provider == self.provider && entry.id == self.model).cloned()
            .or_else(|| ox_ai::model_store::described(&ox_ai::providers::catalog::catalog_model(&self.provider, &self.model).ok()??));
        self.model_metadata_loaded = true;
    }

    pub(crate) fn model_info_from(&self, api: &str, metadata: Option<&super::model_registry::Model>) -> serde_json::Value {
        let mut model = serde_json::json!({"id":self.model,"provider":self.provider,"api":api});
        model["price"] = super::pricing::catalog_price(&self.provider, &self.model, metadata);
        if let Some(metadata) = metadata {
            model["name"] = serde_json::json!(metadata.name);
            model["thinkingLevels"] = serde_json::json!(metadata.thinking_levels);
            model["defaultThinking"] = serde_json::json!(metadata.default_thinking);
            if metadata.public_catalog { model["publicCatalog"]=true.into(); }
            if let Some(source)=&metadata.window_source { model["windowSource"]=source.as_str().into(); }
            if metadata.codex_effort(None).is_some() || (metadata.provider == "openrouter" && metadata.supports_reasoning_effort_updates) {
                model["supportsReasoningEffortUpdates"] = true.into();
            }
            if let Some(default) = metadata.default_model {model["default"]=serde_json::json!(default);}
            if let Some(target) = &metadata.promotes_to {model["promotesTo"]=serde_json::json!(target);}
            if let Some(scope) = &metadata.catalog_scope { model["catalogScope"] = serde_json::json!(scope); }
            if metadata.catalog_unverified { model["catalogStatus"] = serde_json::json!("refresh-required"); }
            if let Some(context) = metadata.context_window { model["contextWindow"] = serde_json::json!(context); }
            if let Some(limits) = &metadata.input_limits { model["inputLimits"] = serde_json::json!(limits); }
        }
        if let Some(context) = self.limits.context_window {
            model["contextWindow"] = serde_json::json!(context);
            model["windowSource"] = "Configured limit".into();
        }
        if let Some(output) = self.output_limit(None).filter(|_| self.provider != "openai-codex") {
            model["maxTokens"] = serde_json::json!(output);
        }
        model
    }

    pub fn responses_api(&self) -> &'static str {
        match self.provider.as_str() {
            "openai-codex" => "openai-codex-responses",
            "azure-openai-responses" => "azure-openai-responses",
            _ => "openai-responses",
        }
    }

    pub fn output_limit(&self, requested: Option<u32>) -> Option<u32> {
        self.limits
            .output(requested, (self.provider == "anthropic-compatible").then_some(8192))
    }

    fn with_api(mut self, api: Api) -> Self {
        let path = self
            .endpoint
            .path()
            .trim_end_matches(self.api.suffix())
            .to_owned()
            + api.suffix();
        self.endpoint.set_path(&path);
        self.api = api;
        self.provider = if api == Api::Anthropic {
            "anthropic-compatible"
        } else {
            "openai-compatible"
        }
        .into();
        self
    }

    pub(crate) fn headers(&self) -> reqwest::header::HeaderMap {
        let mut headers = self.extra_headers.clone();
        if self.provider == "openai-codex" {
            headers.insert("user-agent", HeaderValue::from_static(concat!("ox/", env!("OPENCLIS_CARD_VERSION"))));
            headers.insert("openai-beta", HeaderValue::from_static("responses=experimental"));
            headers.insert("originator", HeaderValue::from_static("ox"));
        }
        if self.api == Api::Anthropic {
            headers.insert("anthropic-version", HeaderValue::from_static("2023-06-01"));
        }
        if let Some(value) = &self.credential {
            if self.provider == "azure-openai-responses" {
                headers.insert("api-key", value.clone());
            } else if self.api == Api::Anthropic {
                headers.insert("x-api-key", value.clone());
            } else {
                let mut bearer = HeaderValue::from_str(&format!(
                    "Bearer {}",
                    value.to_str().expect("validated credential")
                ))
                .expect("validated credential header");
                bearer.set_sensitive(true);
                headers.insert(AUTHORIZATION, bearer);
            }
        }
        headers
    }
}
