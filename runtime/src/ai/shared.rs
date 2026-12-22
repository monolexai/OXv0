use super::client::{Client, Request, StreamTask};
use super::config::Config;
use super::stream::StreamEvent;
use serde_json::{json, Value};
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use tokio::sync::mpsc;

#[derive(Clone)]
pub struct Shared {
    config: Config,
    origin: ox_ai::ProviderOrigin,
    base: String,
    catalog: Option<ox_ai::models::ModelInfo>,
    view: Value,
}

impl Shared {
    pub fn new(config: Config) -> Result<Self, String> {
        let catalog = match config.provider.as_str() {
            "openai-compatible" | "anthropic-compatible" => None,
            provider => match ox_ai::providers::catalog::catalog_model(provider, &config.model) {
                Ok(catalog) => catalog,
                Err(_) if ox_ai::get(provider).is_some() => None,
                Err(_) => return Err("UnsupportedModelRoute: provider has no runtime adapter".into()),
            },
        };
        if config.provider == "azure-openai-responses" && (catalog.is_none() || config.auth_provider.as_deref() != Some("azure-openai-responses")) {
            return Err("UnsupportedModelRoute: Azure requires a canonical model and native auth owner".into());
        }
        let api = if config.provider == "openai-codex" {
            ox_ai::Api::OpenaiCodexResponses
        } else {
            catalog.as_ref().map(|model| model.api).unwrap_or(match config.api {
                super::config::Api::Completions => ox_ai::Api::OpenaiCompletions,
                super::config::Api::Responses => ox_ai::Api::OpenaiResponses,
                super::config::Api::Anthropic => ox_ai::Api::AnthropicMessages,
                super::config::Api::Native => ox_ai::get(&config.provider).map_or(ox_ai::Api::GoogleGenerativeAi, |known| known.api),
            })
        };
        super::config::Api::of(api)?;
        let origin = ox_ai::ProviderOrigin::new(&config.provider, &config.model, api);
        let endpoint = config.endpoint.as_str();
        let mut base = endpoint.strip_suffix(config.api.suffix()).unwrap_or(endpoint).trim_end_matches('/').to_owned();
        if api == ox_ai::Api::OpenaiCodexResponses {
            base = ox_ai::api::openai_codex_responses::responses_url(&base)
                .trim_end_matches("/responses").to_owned();
        }
        let mut view = config.model_info(api.as_str());
        if let Some(model) = catalog.as_ref().filter(|_| api == ox_ai::Api::AnthropicMessages && view["maxTokens"].is_null()) {
            view["maxTokens"] = json!(model.max_tokens);
        }
        if let Some(model) = &catalog {
            view["input"] = json!(model.input);
            if let Some(tools) = model.tools { view["tools"] = json!(tools); }
        }
        Ok(Self { config, origin, base, catalog, view })
    }

    fn request_base(origin: &ox_ai::ProviderOrigin, configured_base: &str, auth: &ox_auth::RequestAuth) -> Result<String, String> {
        if auth.provider_id != origin.provider {
            return Err("authentication does not match the selected model route".into());
        }
        let selected = auth.base_url.as_ref().map(|base| base.as_str()).unwrap_or(configured_base);
        Ok(if origin.api == ox_ai::Api::OpenaiCodexResponses {
            ox_ai::api::openai_codex_responses::responses_url(selected)
                .trim_end_matches("/responses").to_owned()
        } else { selected.trim_end_matches('/').to_owned() })
    }
}

fn custom_auth(config:&Config,provider:&str)->Result<ox_auth::RequestAuth,String> {
    let mut headers=std::collections::BTreeMap::new();
    let mut secret=None;
    let configured_headers=config.headers();
    for (name,value) in configured_headers.iter() {
        let Some(header)=ox_auth::AuthHeader::from_allowlisted(name.as_str()) else {continue};
        let value=value.to_str().map_err(|_|"invalid custom provider credential")?;
        if header==ox_auth::AuthHeader::Authorization {
            secret=Some(ox_auth::SecretString::new(value.strip_prefix("Bearer ").unwrap_or(value)));
        } else if matches!(header,ox_auth::AuthHeader::ApiKey|ox_auth::AuthHeader::XApiKey|ox_auth::AuthHeader::XGoogApiKey) {
            secret=Some(ox_auth::SecretString::new(value));
        }
        headers.insert(header,ox_auth::SecretString::new(value));
    }
    let scheme=if headers.contains_key(&ox_auth::AuthHeader::Authorization) {
        ox_auth::AuthScheme::Bearer
    } else if headers.contains_key(&ox_auth::AuthHeader::XApiKey) {
        ox_auth::AuthScheme::Header(ox_auth::AuthHeader::XApiKey)
    } else if headers.contains_key(&ox_auth::AuthHeader::ApiKey) {
        ox_auth::AuthScheme::Header(ox_auth::AuthHeader::ApiKey)
    } else {
        ox_auth::AuthScheme::Bearer
    };
    Ok(ox_auth::RequestAuth {
        provider_id:provider.into(),source:ox_auth::AuthSource::from("OXV0_API_KEY"),
        kind:ox_auth::CredentialKind::ApiKey,scheme,secret,headers,
        base_url:None,
        ambient:None,refresh_required:false,
    })
}

struct CancelOnDrop(ox_ai::execution::ExecutionContext);
impl Drop for CancelOnDrop { fn drop(&mut self) { self.0.cancel(); } }

fn attempt_receipt(origin: &ox_ai::ProviderOrigin, request: &Request) -> Result<Value, String> {
    if origin.provider.len() > 128 || origin.model.len() > 512
        || request.thinking.as_ref().is_some_and(|value| value.len() > 32) {
        return Err("provider attempt identity exceeds its receipt limit".into());
    }
    Ok(json!({"attemptId":uuid::Uuid::new_v4().to_string(),
        "providerId":origin.provider,"configuredModelId":origin.model,
        "configuredApi":origin.api.as_str(),"requestedThinking":request.thinking,
        "requestedWebSocket":request.websocket}))
}

fn anthropic_options(config: &Config, thinking: Option<&str>, requested: Option<u32>)
    -> Result<ox_ai::api::anthropic_messages::AnthropicRequestOptions, ox_ai::Error> {
    use ox_ai::api::anthropic_messages::{AnthropicRequestOptions, AnthropicThinking};
    if config.provider != "anthropic-compatible" || config.auth_provider.is_some() {
        return ox_ai::anthropic_request_options(&config.provider, &config.model, thinking);
    }
    let origin = ox_ai::ProviderOrigin::new(&config.provider, &config.model, ox_ai::Api::AnthropicMessages);
    let mut options = AnthropicRequestOptions::new(origin);
    options.max_output_tokens = config.output_limit(requested).map(u64::from);
    options.compat.thinking = match thinking {
        None | Some("" | "off") => AnthropicThinking::Disabled,
        Some("minimal" | "low") => AnthropicThinking::Fixed {budget_tokens:2048},
        Some("medium") => AnthropicThinking::Fixed {budget_tokens:8192},
        Some("high") => AnthropicThinking::Fixed {budget_tokens:16384},
        Some("xhigh" | "max") => AnthropicThinking::Fixed {budget_tokens:32768},
        Some(_) => return Err(ox_ai::Error::Usage("unsupported custom Anthropic thinking level".into())),
    };
    Ok(options)
}

impl Client for Shared {
    fn shared_client(&self) -> Option<Arc<dyn Client>> { Some(Arc::new(self.clone())) }
    fn configured_selection(&self) -> Option<Config> {
        self.config.auth_provider.as_ref().map(|_| self.config.clone())
    }
    fn model(&self) -> Option<Value> { Some(self.view.clone()) }
    fn binding(&self) -> Option<Value> {
        let endpoint = match self.origin.api {
            ox_ai::Api::AnthropicMessages if self.config.provider == "anthropic-compatible" => self.config.endpoint.to_string(),
            ox_ai::Api::AnthropicMessages => ox_ai::api::anthropic_messages::messages_url(&self.base),
            ox_ai::Api::OpenaiCompletions => format!("{}/chat/completions", self.base),
            ox_ai::Api::OllamaChat => ox_ai::api::ollama::chat_url(&self.base),
            _ => format!("{}/responses", self.base),
        };
        Some(json!({"endpoint":endpoint,"model":self.view}))
    }

    fn stream(&self, request: Request, output: mpsc::Sender<StreamEvent>) -> StreamTask {
        self.stream_with_cancel(request, output, Arc::new(AtomicBool::new(false)))
    }
}

impl Shared {
    fn stream_with_cancel(&self, request: Request, output: mpsc::Sender<StreamEvent>, cancel: Arc<AtomicBool>) -> StreamTask {
        let config = self.config.clone();
        let origin = self.origin.clone();
        let provider_id = origin.provider.clone();
        let model_id = origin.model.clone();
        let api = origin.api;
        let configured_base = self.base.clone();
        let catalog = self.catalog.clone();
        Box::pin(async move {
            let attempt = attempt_receipt(&origin, &request)?;
            let projected = super::image::project_coordinate_hints(
                &request.messages, api != ox_ai::Api::AnthropicMessages,
            )?;
            let messages = ox_ai::compat::messages(&projected).map_err(|error| error.to_string())?;
            let tools = ox_ai::compat::tools(&request.tools);
            let policy = ox_ai::execution::ExecutionPolicy {
                idle_timeout: request.http.idle_timeout_ms.map(std::time::Duration::from_millis),
                ..Default::default()
            };
            let context = ox_ai::execution::ExecutionContext::new(
                policy,
                cancel,
            ).with_inherited_cache(request.inherited_cache.clone())
                .with_codex_effort(config.model_metadata.as_ref().and_then(|model| model.codex_effort(request.thinking.as_deref())));
            let cancel_on_drop = CancelOnDrop(context.clone());
            request.auth_policy.validate_provider(&provider_id)?;
            let fallback_base = ox_auth::flow(&provider_id).and_then(|flow| flow.key_fallback_base);
            let fallback_route_admitted = fallback_base.is_some_and(|base|
                config.auth_provider.as_deref() == Some(provider_id.as_str())
                && configured_base == base
                && config.endpoint.as_str() == format!("{base}/responses")
                && api == ox_ai::Api::OpenaiResponses && !request.websocket
                && !config.model_metadata.as_ref().is_some_and(|model| model.catalog_scope.is_some()));
            let mut standby_organization = match &request.auth_policy {
                super::auth_policy::AccountPolicy::OAuthThenStandbyKey { organization_ref, .. } => {
                    if !fallback_route_admitted {
                        return Err("UnsupportedCredentialFallback: provider has no declared same-destination credential pair for this transport".into());
                    }
                    Some(organization_ref.clone())
                },
                _ => None,
            };
            let (auth, ticket) = if config.auth_provider.is_some() {
                let provider = provider_id.clone();
                let account_policy = request.auth_policy.clone();
                let captured = tokio::task::spawn_blocking(move || {
                    let captured = ox_auth::resolve_for_dispatch(&provider).map_err(|error| error.to_string())?;
                    if let Some(captured) = &captured {
                        account_policy.check(&captured.ticket)?;
                    }
                    Ok(captured)
                }).await.map_err(|_| "authentication worker failed")?;
                let captured = match captured {
                    Ok(Some(captured)) => captured,
                    result => {
                        let error = match result {
                            Err(error) => error,
                            Ok(None) => ox_auth::sign_in_needed(&provider_id),
                            Ok(Some(_)) => unreachable!(),
                        };
                        let status = if error.starts_with("AccountMismatch") { "account_mismatch" } else { "auth_owner_unavailable" };
                        let (acknowledge, accepted) = tokio::sync::oneshot::channel();
                        output.send(StreamEvent::AuthDispatch {
                            receipt:json!({"schemaVersion":1,"status":status,"boundary":"auth_capture",
                                "providerId":provider_id,"accountPolicy":request.auth_policy,"policy":request.auth_dispatch,
                                "attempt":attempt}),
                            acknowledge,
                        }).await.map_err(|_| "auth refusal receipt owner closed")?;
                        accepted.await.map_err(|_| "auth refusal receipt was not acknowledged")??;
                        return Err(error);
                    }
                };
                (captured.auth, Some(captured.ticket))
            } else {
                if !matches!(request.auth_policy, super::auth_policy::AccountPolicy::FollowOwnerSelection)
                    || request.auth_dispatch == super::auth_policy::DispatchPolicy::SendTime {
                    return Err("explicit endpoint has no auth owner for pinned or send-time policy".into());
                }
                (custom_auth(&config, &provider_id)?, None)
            };
            let stored_oauth = matches!(auth.kind, ox_auth::CredentialKind::OAuth)
                && matches!(&auth.source, ox_auth::AuthSource::AuthStore { provider_id: stored, .. } if stored == &provider_id);
            if standby_organization.is_some() && !stored_oauth {
                return Err("standby recovery requires the stored OAuth primary; environment credentials cannot be bypassed".into());
            }
            if matches!(request.auth_policy, super::auth_policy::AccountPolicy::FollowOwnerSelection)
                && stored_oauth && fallback_route_admitted {
                let primary = ticket.clone().ok_or("stored OAuth selection has no dispatch ticket")?;
                let available = tokio::task::spawn_blocking(move || {
                    ox_auth::default_standby_api_key_available(&primary)
                }).await.map_err(|_| "companion authentication worker failed")?
                    .map_err(|error| error.to_string())?;
                context.check().map_err(|error| error.to_string())?;
                if available { standby_organization = Some(None); }
            }
            let base = Self::request_base(&origin, &configured_base, &auth)?;
            let primary_ticket = ticket.clone();
            let mut cache_account = ticket.as_ref().map(|ticket|ticket.account_ref.clone());
            let account_policy = request.auth_policy.clone();
            let thinking = match &config.model_metadata {
                Some(model) if model.provider == "openrouter" => model.openrouter_effort(request.thinking.as_deref()),
                _ => request.thinking.clone(),
            };
            let max_output = config.output_limit(request.max_output_tokens).map(u64::from);
            let session_id = (request.cache_mode != super::client::CacheMode::Disabled)
                .then_some(request.session_id.clone()).flatten();
            let execution_catalog = catalog.clone();
            let mut auth_presentation = auth.presentation();
            let prepared = ox_ai::runtime_turn::PreparedTurn {
                    origin,
                    base_url: base,
                    catalog: execution_catalog,
                    codex_thinking_levels: config.model_metadata.as_ref()
                        .filter(|metadata| config.provider == "openai-codex" && metadata.catalog_scope.is_some())
                        .map(|metadata| metadata.thinking_levels.clone()),
                    anthropic_options: if api == ox_ai::Api::AnthropicMessages {
                        Some(anthropic_options(&config, thinking.as_deref(), request.max_output_tokens).map_err(|error| error.to_string())?)
                    } else { None },
                    anthropic_endpoint: (config.provider == "anthropic-compatible").then(|| config.endpoint.to_string()),
                    thinking,
                    max_output_tokens: max_output,
                    session_id,
                    websocket: request.websocket,
                };
            let (shared_tx, mut shared_rx) = mpsc::channel(128);
            let (dispatch_tx, mut dispatch_rx) = mpsc::channel(4);
            let primary_context = match ticket {
                Some(ticket) => context.clone().with_auth_dispatch(ticket,
                    if standby_organization.is_some() { ox_auth::AuthDispatchPolicy::SendTime } else { request.auth_dispatch }, dispatch_tx),
                None => { drop(dispatch_tx); context.clone() },
            };
            let execution = prepared.stream(&auth, &messages, &tools, primary_context, shared_tx);
            let (standby_tx, mut standby_rx) = mpsc::channel(4);
            drop(standby_tx);
            let result = drain_provider_observed(execution, &mut shared_rx, &mut dispatch_rx, &mut standby_rx,
                &account_policy, &attempt, &output, &cancel_on_drop.0).await;
            let turn = match result {
                Ok(turn) => turn,
                Err(failure) => {
                    if standby_organization.is_none() || !failure.safe_rejection {
                        failure.report(&output).await?;
                        return Err(failure.message);
                    }
                    context.check().map_err(|error| error.to_string())?;
                    let primary = primary_ticket.ok_or("standby primary ticket missing")?;
                    let organization = standby_organization.flatten();
                    let captured = tokio::task::spawn_blocking(move || {
                        let selected = ox_auth::probe_standby_api_key(&primary, organization.as_deref())
                            .map_err(|error| error.to_string())?.ok_or("standby record unavailable")?;
                        ox_auth::capture_standby_api_key(&selected).map_err(|error| error.to_string())
                    }).await.map_err(|_| "standby authentication worker failed")?;
                    context.check().map_err(|error| error.to_string())?;
                    let captured = match captured {
                        Ok(captured) => captured,
                        Err(error) => { failure.report(&output).await?; return Err(error); },
                    };
                    if captured.auth.kind != ox_auth::CredentialKind::ApiKey
                        || Self::request_base(&prepared.origin, &configured_base, &captured.auth)? != configured_base {
                        return Err("standby authentication does not match the provider-declared native destination".into());
                    }
                    let alternate_attempt = attempt_receipt(&prepared.origin, &request)?;
                    let receipt = json!({"schemaVersion":1,"eventKind":"auth_fallback",
                        "status":"fallback_prepared","accountPolicy":account_policy,
                        "primary":captured.ticket.primary,"selected":captured.ticket.selected,
                        "organizationRef":captured.ticket.organization_ref,
                        "originalRejection":{"httpStatus":failure.http_status},
                        "originalAttempt":attempt,"attempt":alternate_attempt});
                    acknowledge_fallback(receipt, &output, &context).await?;
                    let (shared_tx, mut shared_rx) = mpsc::channel(128);
                    let (dispatch_tx, mut dispatch_rx) = mpsc::channel(4);
                    drop(dispatch_tx);
                    let (standby_tx, mut standby_rx) = mpsc::channel(4);
                    let alternate_context = context.clone().with_standby_auth_dispatch(captured.ticket, standby_tx);
                    auth_presentation = captured.auth.presentation();
                    cache_account = None;
                    let execution = prepared.stream(&captured.auth, &messages, &tools, alternate_context, shared_tx);
                    match drain_provider_observed(execution, &mut shared_rx, &mut dispatch_rx, &mut standby_rx,
                        &account_policy, &alternate_attempt, &output, &cancel_on_drop.0).await {
                        Ok(turn) => turn,
                        Err(failure) => { failure.report(&output).await?; return Err(failure.message); },
                    }
                },
            };
            for call in &turn.tool_calls {
                let arguments = serde_json::from_str(&call.arguments).map_err(|_|"invalid shared tool arguments")?;
                output.send(StreamEvent::ToolCall { id:call.id.clone(), name:call.name.clone(), arguments }).await
                    .map_err(|_|"provider consumer closed")?;
            }
            let mut content=Vec::new();
            if !turn.thinking.is_empty() { content.push(json!({"type":"thinking","thinking":turn.thinking})); }
            if !turn.text.is_empty() || turn.tool_calls.is_empty() { content.push(json!({"type":"text","text":turn.text})); }
            content.extend(turn.tool_calls.iter().map(|call|json!({"type":"toolCall","id":call.id,"name":call.name,"arguments":serde_json::from_str::<Value>(&call.arguments).unwrap_or(Value::Null)})));
            let provider_content = turn.provider_content.as_ref()
                .map(|content| serde_json::to_value(content.as_ref()))
                .transpose().map_err(|_|"could not encode provider continuity")?;
            let reported_cost=super::pricing::recorded_cost(&provider_id,turn.provider_usage.as_ref());
            let usage=turn.usage.map(|usage|usage.to_json()).or_else(||reported_cost.map(|_|json!({}))).map(|mut usage| {
                if let Some(counts) = turn.provider_usage.as_ref().and_then(ox_ai::usage::cache_attribution) {
                    usage["cacheAttribution"] = counts;
                }
                if let Some(cost)=reported_cost {usage["cost"]=json!({"total":cost});}
                let priced_model=turn.response_model.as_deref().unwrap_or(&model_id);
                match ox_auth::server(&provider_id) {
                    Some(server) => super::pricing::apply_server(&mut usage,ox_ai::model_store::server::price(&server,&model_id).as_ref()),
                    None => super::pricing::apply_response(&mut usage,priced_model,&provider_id,turn.service_tier.as_deref(),
                        &chrono::Utc::now().to_rfc3339(),auth_presentation.billing.as_str()),
                }
                usage["billingKind"] = json!(auth_presentation.billing.as_str());
                if auth_presentation.billing == ox_auth::BillingKind::Metered {
                    if let Some(account)=&cache_account {usage["cacheAccountRef"]=json!(account);}
                }
                usage["billingAuthority"] = json!(auth_presentation.authority);
                usage
            });
            let mut metadata=json!({"api":api.as_str(),"provider":provider_id,"model":model_id,
                "content":content,"providerContent":provider_content,"responseId":turn.response_id,
                "responseModel":turn.response_model,"serviceTier":turn.service_tier,"rawStopReason":turn.raw_stop_reason,
                "stopReason":turn.stop_reason,"providerUsage":turn.provider_usage,"usage":usage,
                "credentialKind":auth_presentation.credential,"billingKind":auth_presentation.billing.as_str(),
                "billingAuthority":auth_presentation.authority});
            if let Some(routing) = turn.cache_routing { metadata["cacheRouting"] = routing; }
            output.send(StreamEvent::Metadata(metadata)).await.map_err(|_|"provider consumer closed")?;
            output.send(StreamEvent::Done).await.map_err(|_|"provider consumer closed")?;
            Ok(())
        })
    }
}

struct AttemptFailure {
    message: String,
    http_status: Option<u16>,
    safe_rejection: bool,
    facts: Option<Value>,
}

impl From<String> for AttemptFailure {
    fn from(message: String) -> Self {
        Self { message, http_status: None, safe_rejection: false, facts: None }
    }
}
impl From<&str> for AttemptFailure {
    fn from(message: &str) -> Self { message.to_owned().into() }
}
impl AttemptFailure {
    async fn report(&self, output: &mpsc::Sender<StreamEvent>) -> Result<(), String> {
        if let Some(facts) = &self.facts {
            output.send(StreamEvent::FailureFacts(facts.clone())).await.map_err(|_| "provider consumer closed")?;
        }
        Ok(())
    }
}

async fn acknowledge_fallback(receipt: Value, output: &mpsc::Sender<StreamEvent>,
    context: &ox_ai::execution::ExecutionContext) -> Result<(), String> {
    let (acknowledge, accepted) = tokio::sync::oneshot::channel();
    let send = output.send(StreamEvent::AuthDispatch { receipt, acknowledge });
    tokio::pin!(send);
    loop {
        context.check().map_err(|error| error.to_string())?;
        tokio::select! {
            result = &mut send => { result.map_err(|_| "fallback receipt owner closed")?; break; },
            _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {},
        }
    }
    tokio::pin!(accepted);
    loop {
        context.check().map_err(|error| error.to_string())?;
        tokio::select! {
            result = &mut accepted => {
                result.map_err(|_| "fallback receipt was not acknowledged")??;
                context.check().map_err(|error| error.to_string())?;
                return Ok(());
            },
            _ = output.closed() => return Err("fallback receipt owner closed".into()),
            _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {},
        }
    }
}

async fn drain_provider_observed(execution:impl Future<Output=Result<ox_ai::AssistantTurn,ox_ai::Error>>,
    events:&mut mpsc::Receiver<ox_ai::StreamEvent>,
    dispatch:&mut mpsc::Receiver<ox_ai::execution::AuthDispatchEvent>,
    standby:&mut mpsc::Receiver<ox_ai::execution::StandbyAuthDispatchEvent>,
    account_policy:&super::auth_policy::AccountPolicy,
    attempt:&Value,
    output:&mpsc::Sender<StreamEvent>,
    cancellation:&ox_ai::execution::ExecutionContext)->Result<ox_ai::AssistantTurn,AttemptFailure> {
    let mut execution=Some(Box::pin(execution));
    let mut completed=None;
    let mut closed=false;
    let mut dispatch_closed=false;
    let mut standby_closed=false;
    let mut observed_output=false;
    let started=std::time::Instant::now();
    let mut first_token_ms=None;
    while completed.is_none() || !closed || !dispatch_closed || !standby_closed {
        tokio::select! {
            _=output.closed()=>{
                cancellation.cancel();
                return Err("provider consumer closed".into());
            },
            result=std::future::poll_fn(|cx| {
                let Some(execution)=execution.as_mut() else { return std::task::Poll::Pending; };
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| execution.as_mut().poll(cx)))
                    .unwrap_or_else(|_|std::task::Poll::Ready(Err(ox_ai::Error::Io("provider task failed".into()))))
            }),if completed.is_none()=>{
                completed=Some(result);
                execution=None;
            },
            event=dispatch.recv(),if !dispatch_closed=>match event {
                Some(event)=>{
                    let mut receipt=serde_json::to_value(event.receipt).map_err(|_|"could not encode auth dispatch receipt")?;
                    receipt["accountPolicy"]=json!(account_policy);
                    receipt["boundary"]=json!(event.boundary);
                    receipt["attempt"]=attempt.clone();
                    output.send(StreamEvent::AuthDispatch { receipt, acknowledge:event.acknowledge }).await
                        .map_err(|_|"auth dispatch receipt consumer closed")?;
                },
                None=>dispatch_closed=true,
            },
            event=standby.recv(),if !standby_closed=>match event {
                Some(event)=>{
                    let mut receipt=serde_json::to_value(event.receipt).map_err(|_|"could not encode standby dispatch receipt")?;
                    receipt["accountPolicy"]=json!(account_policy);
                    receipt["boundary"]=json!(event.boundary);
                    receipt["attempt"]=attempt.clone();
                    output.send(StreamEvent::AuthDispatch { receipt, acknowledge:event.acknowledge }).await
                        .map_err(|_|"standby dispatch receipt consumer closed")?;
                },
                None=>standby_closed=true,
            },
            event=events.recv(),if !closed=>match event {
                Some(ox_ai::StreamEvent::TextDelta(text))=>{
                    observed_output |= !text.is_empty();
                    if !text.is_empty() && first_token_ms.is_none() {first_token_ms=Some(started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64);}
                    output.send(StreamEvent::Token(text)).await.map_err(|_|"provider consumer closed")?;
                },
                Some(ox_ai::StreamEvent::ThinkingDelta(text))=>{
                    observed_output |= !text.is_empty();
                    if !text.is_empty() && first_token_ms.is_none() {first_token_ms=Some(started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64);}
                    output.send(StreamEvent::Thinking(text)).await.map_err(|_|"provider consumer closed")?;
                },
                Some(ox_ai::StreamEvent::ToolcallDelta{id,delta})=>{
                    observed_output |= !delta.is_empty();
                    output.send(StreamEvent::ToolArgument{id,delta}).await.map_err(|_|"provider consumer closed")?;
                },
                Some(ox_ai::StreamEvent::ToolcallStart{..} | ox_ai::StreamEvent::Error(_))=>observed_output=true,
                Some(ox_ai::StreamEvent::Done{text,thinking,..})=>observed_output |= !text.is_empty() || !thinking.is_empty(),
                Some(_)=>{},
                None=>closed=true,
            }
        }
    }
    let result=completed.expect("loop waits for task completion");
    if let (Ok(turn),Some(provider),Some(model)) = (&result,
        attempt["providerId"].as_str(),attempt["configuredModelId"].as_str()) {
        if let Some(usage)=&turn.usage {
            output.send(StreamEvent::RequestTiming(super::speed::Timing {
                provider:provider.into(),model:turn.response_model.as_deref().unwrap_or(model).into(),tier:turn.service_tier.clone(),
                ttft_ms:first_token_ms,elapsed_ms:started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64,tokens:usage.output,
            })).await.map_err(|_|"provider timing consumer closed")?;
        }
    }
    if let Err(error)=result {
        let http_status=error.http_status();
        let network_failure=error.network_failure();
        let kind=match &error {
            ox_ai::Error::Deny(_)=>"denied",ox_ai::Error::Custody(_)=>"authentication",
            ox_ai::Error::Usage(_)=>"usage",ox_ai::Error::Io(_)=>"io",
            ox_ai::Error::Limited(_)=>"budget",
            ox_ai::Error::Model(_) if matches!(network_failure,Some(ox_ai::NetworkFailureKind::Timeout))=>"timeout",
            ox_ai::Error::Model(_) if network_failure.is_some()=>"network",
            ox_ai::Error::Model(_) if http_status.is_some_and(|status|matches!(status,500|502|503|504|520|524))=>"transient",
            ox_ai::Error::Model(_)=>"provider",
        };
        let retryable=if !matches!(&error,ox_ai::Error::Model(_)) {Some(false)}
            else if network_failure.is_some() {Some(true)}
            else {http_status.and_then(|status|match status {
                500|502|503|504|520|524=>Some(true),
                400..=499 if status!=429=>Some(false),
                _=>None,
            })};
        let safe_rejection=!observed_output && error.network_failure().is_none()
            && !ox_ai::overflow::is_context_error(&error.to_string())
            && (http_status==Some(401) || (http_status==Some(429) && error.detail().is_some()));
        let mut facts = json!({"kind":kind,"httpStatus":http_status,"retryable":retryable});
        if let Some(provider_error) = error.provider_error() {
            facts["providerError"] = json!(provider_error);
        }
        return Err(AttemptFailure { message:error.to_string(), http_status, safe_rejection,
            facts:Some(facts) });
    }
    Ok(result.expect("error returned above"))
}

