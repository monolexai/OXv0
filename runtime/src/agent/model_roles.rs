use super::state::AgentState;
pub fn resolve(state:&AgentState,role:&str)->Result<Option<(String,String)>,String> {
    let Some(value)=state.saved_defaults["modelRoles"][role].as_str() else{return Ok(None);};
    let (provider,id)=value.split_once('/').filter(|(p,m)|!p.is_empty()&&!m.is_empty())
        .ok_or("model role must name provider/model")?;
    Ok(Some((provider.into(),id.into())))
}

pub fn presentation(state:&AgentState)->serde_json::Value {
    use serde_json::json;
    let current=state.provider_model.as_ref().and_then(|model|
        Some((model["provider"].as_str()?.to_owned(),model["id"].as_str()?.to_owned())));
    let catalog=state.catalog.value();
    let mut facts=Vec::new();
    for role in ["task","compact","plan"] {
        let (selected,configured)=match resolve(state,role) {
            Ok(Some(model))=>(Some(model),true),
            Ok(None)=>(current.clone(),false),
            Err(_)=>continue,
        };
        if let Some((provider,id))=selected.filter(|(provider,id)|!provider.is_empty()&&!id.is_empty()) {
            let mut fact=json!({"role":role,"model":format!("{provider}/{id}"),"configured":configured});
            let model=state.provider_model.as_ref().filter(|model|model["provider"]==provider&&model["id"]==id)
                .or_else(||catalog["models"].as_array()?.iter().find(|model|model["provider"]==provider&&model["id"]==id));
            if let Some(model)=model {
                if let Some((thinking,source))=thinking_fact(state,role,&provider,&id,model) {
                    fact["thinking"]=json!(thinking);
                    fact["thinkingSource"]=json!(source);
                }
            }
            facts.push(fact);
        }
    }
    json!(facts)
}

fn thinking_fact(state:&AgentState,role:&str,provider:&str,id:&str,model:&serde_json::Value)->Option<(String,&'static str)> {
    let supported=|level:&str|crate::ai::thinking::validate(Some(model),level).is_ok();
    for entry in state.session.active_entries().into_iter().rev() {
        if entry["type"]=="model_change"&&entry["role"]==role&&entry["provider"]==provider&&entry["modelId"]==id {
            if let Some(level)=entry["thinkingLevel"].as_str().filter(|level|supported(level)) {
                return Some((level.into(),"recorded_role"));
            }
            break;
        }
    }
    let current=state.provider_model.as_ref().is_some_and(|current|current["provider"]==provider&&current["id"]==id);
    if current&&state.session.active_entries().iter().any(|entry|crate::session::view::thinking_choice(entry)) {
        let level=state.thinking();
        if supported(&level) {return Some((level,"recorded_session"));}
    }
    let key=format!("{provider}/{id}");
    if let Some(level)=state.saved_defaults["modelThinkingLevels"][&key].as_str().filter(|level|supported(level)) {
        return Some((level.into(),"configured_model"));
    }
    if current {
        let level=state.thinking();
        if supported(&level) {return Some((level,"session_model"));}
    }
    model["defaultThinking"].as_str().filter(|level|supported(level))
        .map(|level|(level.into(),"model_default"))
}
