use super::state::AgentState;
use serde_json::{json,Value};

pub enum Change {
    #[cfg(unix)]
    DelegatedModel { expected: Value, provider: String, id: String },
    Prediction(bool),
    ModelRole { role:String, model:Option<String> },
    Model {provider:String,id:String},
    ModelAndThinking {provider:String,id:String,level:String},
    Thinking(String),
    ModelThinking { key: String, level: Option<String> },
    QueueMode { follow_up: bool, all: bool },
    AutoRetry(bool),
    AutoCompaction(bool),
    CycleThinking,
    CycleModel,
    Transport(String),
    HttpIdleTimeout(Option<u64>),
    AuthPolicy(crate::ai::auth_policy::AccountPolicy),
    PinCurrentAccount,
    AuthDispatch(crate::ai::auth_policy::DispatchPolicy),
    Trust(String),
    TemplatePaths(Vec<String>),
    SkillPaths(Vec<String>),
}

pub(crate) fn model_control_revision(state: &AgentState) -> Value {
    json!({"leaf":state.session.leaf_id(),"bytes":state.session.management_revision()})
}

pub fn apply(state:&mut AgentState,change:Change,persist:bool)->Result<Value,String> {
    #[cfg(unix)]
    let change = match change {
        Change::DelegatedModel { expected, provider, id } => {
            if state.selectable_models {
                if let Some(inputs)=&state.child_inputs {state.catalog.reload_in(inputs);}
                else if let Some(config)=&state.resources {state.catalog.reload_at(config);}
                else {state.catalog.reload();}
            }
            let observed = state.inspect(super::types::Query::ModelControl);
            if ["sessionId", "sessionGeneration"].iter().any(|field| observed[*field] != expected[*field])
                || state.child_bootstrap.is_some() {
                return Ok(json!({"delegationStatus":"refused","reason":"reviewed_source_changed"}));
            }
            if state.running || state.changing {
                let pending = json!({"kind":"model","provider":provider,"id":id});
                state.pending_settings.push_back((state.generation, Change::DelegatedModel { expected, provider, id }, false));
                return Ok(json!({"delegationStatus":"accepted","pending":true,"pendingSetting":pending}));
            }
            let Ok((model, prepared)) = prepare_model(state, &provider, &id) else {
                return Ok(json!({"delegationStatus":"refused","reason":"model_unavailable"}));
            };
            let mut result = apply_model_with_recents(state, model, prepared, false)?;
            result["delegationStatus"] = json!("accepted");
            result["modelControlRevision"] = model_control_revision(state);
            return Ok(result);
        },
        other => other,
    };

    if let Some(prepared) = &state.child_bootstrap {
        if persist { return Err("child bootstrap cannot save global defaults".into()); }
        match &change {
            Change::ModelRole{..}|Change::Prediction(_)|Change::ModelAndThinking{..}=>return Err("child bootstrap cannot change root model roles, prediction or combined selection".into()),
            Change::Model { provider, id } if prepared.data.model["provider"] != *provider || prepared.data.model["id"] != *id =>
                return Err("child model is fixed by its bootstrap".into()),
            Change::Thinking(level) if prepared.data.limits.reasoning_effort.as_ref() != Some(level) =>
                return Err("child effort is fixed by its bootstrap".into()),
            Change::CycleModel | Change::CycleThinking | Change::ModelThinking { .. } | Change::Trust(_) | Change::TemplatePaths(_) | Change::SkillPaths(_)
                | Change::AuthPolicy(_) | Change::PinCurrentAccount | Change::AuthDispatch(_) =>
                return Err("child configuration is fixed by its bootstrap".into()),
            _ => {}
        }
    }
    if state.running {
        let pending = queued_value(&change,persist);
        state.pending_settings.push_back((state.generation,change,persist));
        return Ok(json!({"pending":true,"pendingSetting":pending,"sessionGeneration":state.generation}));
    }
    if persist { return super::defaults::save(state, &change); }
    match change {
        #[cfg(unix)]
        Change::DelegatedModel { .. } => Err("delegated_model_unvalidated".into()),
        Change::Prediction(enabled)=>{state.prediction_enabled=Some(enabled);Ok(state.snapshot())},
        Change::ModelRole{..}=>Err("model roles require persist=true".into()),
        Change::PinCurrentAccount => {
            let policy = current_account_pin(state)?;
            apply(state, Change::AuthPolicy(policy), false)
        }
        Change::AuthPolicy(policy) => {
            policy.validate()?;
            if let Some(provider) = state.provider_model.as_ref().and_then(|model| model["provider"].as_str()) {
                policy.validate_provider(provider)?;
            }
            let dispatch = state.auth_dispatch;
            persist_auth_policy(state, &policy, dispatch)?;
            state.auth_policy = policy;
            Ok(state.snapshot())
        }
        Change::AuthDispatch(policy) => {
            let account = state.auth_policy.clone();
            persist_auth_policy(state, &account, policy)?;
            state.auth_dispatch = policy;
            Ok(state.snapshot())
        }
        Change::QueueMode { follow_up, all } => {
            state.queue.set_mode(follow_up, all);
            Ok(state.snapshot())
        }
        Change::AutoRetry(enabled) => { state.retry.enabled = enabled; Ok(state.snapshot()) }
        Change::AutoCompaction(enabled) => super::auto_compaction::set_enabled(state, enabled),
        Change::ModelThinking { .. } => Err("model thinking defaults require persist=true".into()),
        Change::CycleModel => {
            let prepared = if state.selectable_models {
                Some(crate::ai::catalog::prepare_next(state.provider_model.as_ref())?)
            } else { None };
            let model = prepared.as_ref().and_then(|client| client.model())
                .or_else(|| state.provider_model.clone()).ok_or("no authenticated model available")?;
            apply_model(state, model, prepared)?;
            Ok(state.snapshot())
        }
        Change::CycleThinking => {
            let levels = crate::ai::thinking::levels(state.provider_model.as_ref());
            if levels.is_empty() { return Err("no provider model configured".into()); }
            let current = state.thinking();
            let index = levels.iter().position(|level| *level == current).map_or(0, |index| (index + 1) % levels.len());
            apply(state, Change::Thinking(levels[index].into()), false)
        }
        Change::SkillPaths(paths) => {
            crate::resources::skills::resolve_paths(&state.cwd, &paths)?;
            state.skill_paths = paths;
            Ok(state.snapshot())
        }
        Change::TemplatePaths(paths) => {
            if paths.iter().any(|path| path.len() > 4096 || path.trim_matches(crate::resources::template_args::whitespace).is_empty()) {
                return Err("template paths require nonempty paths up to 4096 bytes each".into());
            }
            state.template_paths = paths;
            Ok(state.snapshot())
        }
        Change::Trust(choice) => crate::resources::trust::set(&state.cwd,
            state.resources.as_ref().ok_or("resource configuration unavailable")?, &choice),
        Change::Transport(transport) => {
            state.transport = transport;
            Ok(state.snapshot())
        }
        Change::HttpIdleTimeout(timeout) => {
            if timeout.is_some_and(|ms| ms == 0 || ms > 86_400_000) {
                return Err("HTTP idle timeout must be null or 1..86400000 milliseconds".into());
            }
            state.http.idle_timeout_ms = timeout;
            Ok(state.snapshot())
        }
        Change::ModelAndThinking{provider,id,level}=>{
            let (model,prepared)=prepare_model(state,&provider,&id)?;
            apply_model_and_thinking(state,model,prepared,&level)
        }
        Change::Model{provider,id}=>{
            let (model,prepared)=prepare_model(state,&provider,&id)?;
            apply_model(state, model, prepared)
        }
        Change::Thinking(level)=>{
            if level=="auto" {
                super::auto_thinking::available(state)?;
                let resolved=super::auto_thinking::fallback(state);
                state.session.append("thinking_level_change",json!({"thinkingLevel":resolved,"configured":"auto"})).map_err(|e|e.to_string())?;
                return Ok(json!({"level":"auto","resolved":resolved}));
            }
            crate::ai::thinking::validate(state.provider_model.as_ref(), &level)?;
            state.session.append("thinking_level_change",json!({"thinkingLevel":level})).map_err(|error|error.to_string())?;
            Ok(json!({"level":level}))
        }
    }
}

fn prepare_model(state:&AgentState,provider:&str,id:&str)->Result<(Value,Option<Box<dyn crate::ai::client::Client>>),String> {
    let prepared=if state.child_bootstrap.is_some() {
        None
    } else if state.selectable_models {
        Some(if let Some(inputs)=&state.child_inputs {
            crate::ai::catalog::prepare_selection_in(inputs.clone(),provider,id)?
        } else {crate::ai::catalog::prepare_selection(provider,id)?})
    } else if let Some(config)=state.configured_selection.as_ref().filter(|_|state.child_inputs.is_none()) {
        Some(crate::ai::catalog::reselect_configured(config,
            state.resources.as_ref().ok_or("resource configuration unavailable")?,provider,id)?)
    } else {None};
    let model=prepared.as_ref().and_then(|client|client.model())
        .or_else(||state.provider_model.clone()).ok_or("no provider model configured")?;
    if model["provider"]!=provider||model["id"]!=id{return Err("model is not in the configured provider catalog".into());}
    Ok((model,prepared))
}

pub(crate) fn queued_value(change: &Change, persist: bool) -> Value {
    let mut value = match change {
        Change::Model{provider,id}=>json!({"kind":"model","provider":provider,"id":id}),
        Change::ModelAndThinking{provider,id,level}=>json!({"kind":"model","provider":provider,"id":id,"thinkingLevel":level}),
        Change::Thinking(level)=>json!({"kind":"thinking","level":level}),
        Change::ModelThinking{key,level}=>json!({"kind":"modelThinking","key":key,"level":level}),
        Change::CycleModel=>json!({"kind":"cycleModel"}),
        Change::CycleThinking=>json!({"kind":"cycleThinking"}),
        #[cfg(unix)]
        Change::DelegatedModel{provider,id,..}=>json!({"kind":"model","provider":provider,"id":id}),
        _=>Value::Null,
    };
    if persist && value.is_object() { value["persist"] = json!(true); }
    value
}

pub(crate) fn apply_pending(state: &mut AgentState) {
    if state.running || state.changing || state.shutdown { return; }
    while let Some((generation,change,persist)) = state.pending_settings.pop_front() {
        if generation != state.generation {
            state.pending_settings_error = Some("queued model setting cancelled by session change".into());
            continue;
        }
        let requested = queued_value(&change,persist);
        let result = apply(state,change,persist);
        if let Err(error) = &result { state.pending_settings_error = Some(error.clone()); }
        let fact = json!({"requested":requested,"applied":result.is_ok(),"error":result.err()});
        if let Err(error) = state.session.record_execution("model_setting_settled",fact) {
            state.pending_settings_error = Some(error.to_string());
            state.shutdown = true;
            break;
        }
    }
}

pub(crate) fn current_account_pin(state: &AgentState) -> Result<crate::ai::auth_policy::AccountPolicy, String> {
    let provider = state.provider_model.as_ref().and_then(|model| model["provider"].as_str())
        .ok_or("select an authenticated provider before pinning an account")?;
    if matches!(provider, "openai-compatible" | "anthropic-compatible") {
        return Err("custom endpoint has no auth owner account to pin".into());
    }
    let ticket = ox_auth::probe_dispatch_ticket(provider).map_err(|error| error.to_string())?
        .ok_or("selected provider has no current auth owner account")?;
    Ok(crate::ai::auth_policy::AccountPolicy::from_ticket(&ticket))
}

pub(crate) fn persist_auth_policy(state: &mut AgentState, policy: &crate::ai::auth_policy::AccountPolicy,
    dispatch: crate::ai::auth_policy::DispatchPolicy) -> Result<(), String> {
    state.session.append("auth_policy_change", json!({"schema":"ox.auth-policy.v1","schemaVersion":1,
        "accountPolicy":policy,"authDispatchPolicy":dispatch})).map_err(|error| error.to_string())?;
    Ok(())
}

fn apply_model_and_thinking(state:&mut AgentState,model:Value,prepared:Option<Box<dyn crate::ai::client::Client>>,level:&str)->Result<Value,String> {
    let resolved=if level=="auto" {
        super::auto_thinking::available_for(Some(&model))?;
        super::auto_thinking::fallback_for(state,Some(&model))
    } else {crate::ai::thinking::validate(Some(&model),level)?;level.to_owned()};
    let compaction=crate::session::compaction::settings::resolve(&state.saved_defaults,Some(&model),&state.compaction_settings)?;
    super::tool_context::validate_model(&state.session,Some(&model))?;
    let provider=model["provider"].as_str().ok_or("invalid model provider")?;
    let id=model["id"].as_str().ok_or("invalid model ID")?;
    state.auth_policy.validate_provider(provider)?;
    let mut record=json!({"provider":provider,"modelId":id,"thinkingLevel":resolved});
    if level=="auto" {record["configured"]=json!("auto");}
    state.session.append("model_change",record).map_err(|error|error.to_string())?;
    state.provider_model=Some(model.clone());state.compaction_settings=compaction;
    if let Some(client)=prepared {state.pending_client=Some((state.generation,client));}
    let mut result=model;
    if let Some(config)=&state.resources {
        if let Err(error)=crate::ai::recent_models::record(&config.agent_dir,result["provider"].as_str().unwrap_or(""),result["id"].as_str().unwrap_or("")) {
            result["recentModelsWarning"]=json!(error);
        }
    }
    result["autoCompactionThresholdTokens"] = json!(super::auto_compaction::threshold_tokens(state));
    result["thinkingLevel"]=json!(resolved);result["configuredThinking"]=json!(level);Ok(result)
}

fn apply_model(state: &mut AgentState, model: Value, prepared: Option<Box<dyn crate::ai::client::Client>>) -> Result<Value, String> {
    apply_model_with_recents(state,model,prepared,true)
}
fn apply_model_with_recents(state: &mut AgentState, model: Value, prepared: Option<Box<dyn crate::ai::client::Client>>, record_recents:bool) -> Result<Value,String> {
    let compaction = crate::session::compaction::settings::resolve(&state.saved_defaults,
        Some(&model), &state.compaction_settings)?;
    super::tool_context::validate_model(&state.session, Some(&model))?;
    let provider = model["provider"].as_str().ok_or("invalid model provider")?;
    let id = model["id"].as_str().ok_or("invalid model ID")?;
    state.auth_policy.validate_provider(provider)?;
    let override_level = state.child_bootstrap.as_ref().and_then(|prepared| prepared.data.limits.reasoning_effort.clone())
        .or_else(|| state.saved_defaults["modelThinkingLevels"][format!("{provider}/{id}")].as_str().map(str::to_owned));
    state.session.append("model_change",json!({"provider":provider,"modelId":id})).map_err(|error|error.to_string())?;
    state.provider_model = Some(model.clone());
    state.compaction_settings = compaction;
    if let Some(client) = prepared { state.pending_client = Some((state.generation, client)); }
    let (_, previous) = crate::session::view::configuration(&state.session);
    if override_level.is_some() || crate::ai::thinking::validate(Some(&model), &previous).is_err() {
        let level = override_level.as_deref().unwrap_or_else(|| crate::ai::thinking::default_level(Some(&model)));
        if let Err(error) = state.session.append("thinking_level_change",json!({"thinkingLevel":level})) {
            return Err(format!("model {provider}/{id} committed, but thinking change to {level} was not acknowledged: {error}; \
                last confirmed thinking level: {previous}; effective thinking level: {}; \
                stored effort may differ after an I/O failure; reopen the journal before continuing", state.thinking()));
        }
    }
    let mut result = model;
    if let Some(config) = state.resources.as_ref().filter(|_|record_recents) {
        if let Err(error) = crate::ai::recent_models::record(&config.agent_dir,
            result["provider"].as_str().unwrap_or(""),result["id"].as_str().unwrap_or("")) {
            result["recentModelsWarning"] = json!(error);
        }
    }
    result["autoCompactionThresholdTokens"] = json!(super::auto_compaction::threshold_tokens(state));
    result["thinkingLevel"] = json!(state.thinking());
    Ok(result)
}

