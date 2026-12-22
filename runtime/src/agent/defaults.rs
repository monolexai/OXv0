use super::{settings::Change, state::AgentState};
use serde_json::{json, Map, Value};

pub fn save(state: &mut AgentState, change: &Change) -> Result<Value, String> {
    let mut updates = Map::new();
    match change {
        #[cfg(unix)]
        Change::DelegatedModel { .. } => return Err("delegated model cannot persist defaults".into()),
        Change::ModelAndThinking{..}=>return Err("combined model/effort selection is session-only".into()),
        Change::Prediction(enabled)=>{updates.insert("predictionEnabled".into(),json!(enabled));},
        Change::ModelRole{role,model}=>{
            let mut roles=state.saved_defaults["modelRoles"].as_object().cloned().unwrap_or_default();
            if let Some(model)=model {
                let (provider,id)=model.split_once('/').filter(|(p,m)|!p.is_empty()&&!m.is_empty()).ok_or("role model must be provider/model")?;
                crate::ai::catalog::prepare_selection(provider,id)?;
                roles.insert(role.clone(),json!(model));
            } else {roles.remove(role);}
            updates.insert("modelRoles".into(),Value::Object(roles));
        }
        Change::PinCurrentAccount => {
            let policy = super::settings::current_account_pin(state)?;
            return save(state, &Change::AuthPolicy(policy));
        }
        Change::AuthPolicy(policy) => {
            policy.validate()?;
            updates.insert("accountPolicy".into(), json!(policy));
        }
        Change::AuthDispatch(policy) => { updates.insert("authDispatchPolicy".into(), json!(policy)); }
        Change::QueueMode { follow_up, all } => {
            updates.insert(if *follow_up { "followUpMode" } else { "steeringMode" }.into(),
                json!(if *all { "all" } else { "one-at-a-time" }));
        }
        Change::AutoRetry(enabled) => { updates.insert("autoRetryEnabled".into(), json!(enabled)); }
        Change::AutoCompaction(enabled) => {
            updates.insert("autoCompactionEnabled".into(), json!(enabled));
        }
        Change::ModelThinking { key, level } => {
            let config = state.resources.as_ref().ok_or("resource configuration unavailable")?;
            let saved = crate::preferences::load(config);
            let mut levels = saved["modelThinkingLevels"].as_object().cloned().unwrap_or_default();
            if let Some(level) = level { levels.insert(key.clone(), json!(level)); }
            else { levels.remove(key); }
            updates.insert("modelThinkingLevels".into(), json!(levels));
        }
        Change::CycleThinking => return Err("save an explicit default thinking level".into()),
        Change::CycleModel => return Err("save an explicit default model".into()),
        Change::Model { provider, id } => {
            updates.insert("defaultProvider".into(), json!(provider));
            updates.insert("defaultModel".into(), json!(id));
        }
        Change::Thinking(level) => {
            if level=="auto" {super::auto_thinking::available(state)?;}
            updates.insert("defaultThinkingLevel".into(), json!(level));
        }
        Change::Transport(transport) => {
            if !matches!(transport.as_str(), "sse" | "auto" | "websocket") { return Err("native transport supports sse, auto or websocket".into()); }
            if transport == "websocket" && !state.provider_model.as_ref().is_some_and(|model|
                matches!(model["api"].as_str(), Some("openai-responses" | "openai-codex-responses"))) {
                return Err("configured provider supports SSE only; WebSocket requires a Responses adapter".into());
            }
            updates.insert("transport".into(), json!(transport));
        }
        Change::HttpIdleTimeout(timeout) => {
            if timeout.is_some_and(|ms| ms == 0 || ms > 86_400_000) { return Err("HTTP idle timeout must be null or 1..86400000 milliseconds".into()); }
            updates.insert("httpIdleTimeoutMs".into(), json!(timeout));
        }
        Change::SkillPaths(paths) | Change::TemplatePaths(paths) => {
            let paths = crate::resources::skills::resolve_paths(&state.cwd, paths)?;
            let paths = paths.iter().map(|path| path.to_str().ok_or("resource path must be UTF-8")).collect::<Result<Vec<_>, _>>()?;
            updates.insert(if matches!(change, Change::SkillPaths(_)) {"skillPaths"} else {"templatePaths"}.into(), json!(paths));
        }
        Change::Trust(_) => return Err("trust decisions already persist in the trust store".into()),
    }
    let config = state.resources.as_ref().ok_or("resource configuration unavailable")?;
    state.saved_defaults = crate::preferences::visible(&crate::preferences::save(config, updates)?);
    Ok(json!({"savedDefaults":state.saved_defaults,"savedOnly":true}))
}

pub(crate) fn restore_thinking(state: &mut AgentState) {
    state.initial_thinking = "off".into();
    state.initial_model_thinking = Value::Null;
    if state.session.entries().is_empty() {
        state.initial_thinking = state.saved_defaults["defaultThinkingLevel"].as_str().unwrap_or("off").into();
        state.initial_model_thinking = state.saved_defaults["modelThinkingLevels"].clone();
    }
}

pub fn restore(state: &mut AgentState) -> Result<(), String> {
    restore_thinking(state);
    restore_auth_policy(state)?;
    let saved = &state.saved_defaults;
    for (key, target) in [("autoRetryEnabled", &mut state.retry.enabled), ("autoCompactionEnabled", &mut state.compaction_settings.enabled)] {
        if let Some(value) = saved.get(key).and_then(Value::as_bool) { *target = value; }
    }
    if saved.get("autoCompactionEnabled").is_some() { state.compaction_settings.chosen = true; }
    state.compaction_settings = crate::session::compaction::settings::resolve(saved,
        state.provider_model.as_ref(), &state.compaction_settings)?;
    if state.provider_model.is_some() {
        super::tool_context::validate_model(&state.session, state.provider_model.as_ref())?;
    }
    for (key, target) in [("steeringMode", &mut state.queue.steering_mode), ("followUpMode", &mut state.queue.follow_up_mode)] {
        if let Some(mode) = saved.get(key).and_then(Value::as_str).and_then(ox_queue::QueueMode::parse) {
            *target = mode;
        }
    }
    if let Some(transport) = saved.get("transport").and_then(Value::as_str).filter(|value| matches!(*value, "sse" | "auto" | "websocket")) {
        state.transport = transport.into();
    }
    if let Some(value) = saved.get("httpIdleTimeoutMs") {
        if value.is_null() { state.http.idle_timeout_ms = None; }
        else if let Some(ms) = value.as_u64().filter(|ms| *ms > 0 && *ms <= 86_400_000) { state.http.idle_timeout_ms = Some(ms); }
    }
    for (key, target) in [("skillPaths", &mut state.skill_paths), ("templatePaths", &mut state.template_paths)] {
        if let Some(value) = saved.get(key).and_then(Value::as_array) {
            *target = value.iter().filter_map(Value::as_str).map(str::to_owned).collect();
        }
    }
    Ok(())
}

pub(crate) fn restore_auth_policy(state: &mut AgentState) -> Result<(), String> {
    let (policy, dispatch) = resolve_auth_policy(&state.session, &state.saved_defaults)?;
    state.auth_policy = policy;
    state.auth_dispatch = dispatch;
    Ok(())
}

pub(crate) fn resolve_auth_policy(session: &crate::session::tree::Session, saved_defaults: &Value)
    -> Result<(crate::ai::auth_policy::AccountPolicy, crate::ai::auth_policy::DispatchPolicy), String> {
    resolve_auth_policy_at(session, saved_defaults, session.leaf_id())
}

pub(crate) fn resolve_auth_policy_at(session: &crate::session::tree::Session, saved_defaults: &Value,
    leaf: Option<&str>) -> Result<(crate::ai::auth_policy::AccountPolicy, crate::ai::auth_policy::DispatchPolicy), String> {
    let entry = session.entries_to(leaf).map_err(|error| error.to_string())?.into_iter().rev()
        .find(|entry| entry["type"] == "auth_policy_change").cloned();
    match entry {
        Some(entry) => auth_policy_in(&entry),
        None if session.entries().is_empty() => Ok(auth_policy_in(saved_defaults).unwrap_or_else(|error| {
            eprintln!("The saved account choice was not used: {error}. This session uses the signed-in account.");
            Default::default()
        })),
        None => Ok(Default::default()),
    }
}

fn auth_policy_in(values: &Value) -> Result<(crate::ai::auth_policy::AccountPolicy, crate::ai::auth_policy::DispatchPolicy), String> {
    let policy = values.get("accountPolicy").cloned().map(serde_json::from_value)
        .transpose().map_err(|_| "invalid account policy")?.unwrap_or_default();
    let dispatch = values.get("authDispatchPolicy").cloned().map(serde_json::from_value)
        .transpose().map_err(|_| "invalid auth dispatch policy")?.unwrap_or_default();
    let policy: crate::ai::auth_policy::AccountPolicy = policy;
    policy.validate()?;
    Ok((policy, dispatch))
}
