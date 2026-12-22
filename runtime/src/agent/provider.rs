use crate::{
    ai::client::Client,
    session::{tree::Session, view::configuration},
};
use serde_json::json;

pub fn prepare(state: &mut super::state::AgentState, client: &impl Client) -> Result<(), String> {
    super::auto_compaction::refresh(state)?;
    if !state.session.active_entries().iter().any(|entry| entry["type"] == "auth_policy_change") {
        let policy = state.auth_policy.clone();
        let dispatch = state.auth_dispatch;
        super::settings::persist_auth_policy(state, &policy, dispatch)?;
    }
    let thinking = state.thinking();
    let automatic = super::auto_thinking::configured(state);
    let session = &mut state.session;
    validate(session, client)?;
    let Some(model) = client.model() else {
        return Ok(());
    };
    let (selected, _) = configuration(session);
    if !selected.is_object() {
        session.append("model_change", json!({"provider":model["provider"],"modelId":model["id"]}))
            .map_err(|error| error.to_string())?;
    }
    if !session.active_entries().iter().any(|entry| entry["type"] == "thinking_level_change")
        || configuration(session).1 != thinking {
        let mut choice = json!({"thinkingLevel":thinking});
        if automatic { choice["configured"] = json!("auto"); }
        session.append("thinking_level_change", choice)
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

pub fn validate(session: &Session, client: &impl Client) -> Result<(), String> {
    let Some(model) = client.model() else { return Ok(()); };
    let (selected, _) = configuration(session);
    let fallback=session.active_entries().iter().rev().find(|entry|entry["type"]=="model_change")
        .is_some_and(|entry|matches!(entry["role"].as_str(),Some("fallback"|"plan"))
            && entry["provider"]==model["provider"] && entry["modelId"]==model["id"]);
    if selected.is_object() {
        if !fallback && (selected["id"] != model["id"] || selected["provider"] != model["provider"]) {
            return Err("session model differs from explicit provider configuration".into());
        }
    }
    Ok(())
}
