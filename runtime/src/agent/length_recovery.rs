use super::{r#loop::emit, state::AgentState, types::{CompactionReason, EngineCommand, EngineEvent}};
use crate::ai::client::Client;
use serde_json::Value;
use tokio::sync::mpsc;

pub(super) fn eligible(state: &AgentState, message: &Value) -> bool {
    state.compaction_settings.enabled && !state.abort && !state.shutdown
        && state.provider_model.as_ref().is_some_and(|model|
            crate::ai::overflow::recoverable_length(message, model))
}

pub(super) async fn run(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    message: Value,
    recovered: &mut bool,
) -> Result<bool, String> {
    let id = state.session.leaf_id().ok_or("missing truncated reply entry")?.to_owned();
    let calls: Vec<_> = message["content"].as_array().ok_or("invalid assistant content")?
        .iter().filter(|block| block["type"] == "toolCall").cloned().collect();
    let _ = emit(state, commands, output, EngineEvent::MessageEnd(message)).await;
    let mut identities = vec![id];
    for call in calls {
        let result = super::tool_turn::truncated(&call);
        identities.push(state.session.append_message(result.clone()).map_err(|e| e.to_string())?);
        if !state.abort && !state.shutdown {
            let _ = emit(state, commands, output, EngineEvent::ToolEnd(result.clone())).await;
            let _ = emit(state, commands, output, EngineEvent::MessageEnd(result)).await;
        }
    }
    state.session.omit_context_entries(&identities).map_err(|e| e.to_string())?;
    if state.abort || state.shutdown { return Err("aborted".into()); }
    if *recovered {
        return Err("The reply was cut short again after OX shortened the context and retried.".into());
    }
    *recovered = true;
    super::auto_compaction::run_reason(state, client, commands, output,
        CompactionReason::Overflow, true).await
}

