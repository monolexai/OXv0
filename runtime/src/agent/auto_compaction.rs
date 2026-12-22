use super::{
    r#loop::emit,
    state::AgentState,
    types::{CompactionReason, EngineCommand, EngineEvent},
};
use crate::{ai::client::Client, session::compaction};
use serde_json::Value;
use tokio::sync::mpsc;

pub fn set_enabled(state: &mut AgentState, enabled: bool) -> Result<Value, String> {
    let mut effective = compaction::settings::resolve(&state.saved_defaults,
        state.provider_model.as_ref(), &state.compaction_settings)?;
    effective.enabled = enabled;
    effective.chosen = true;
    state.compaction_settings = effective;
    Ok(state.snapshot())
}

pub fn refresh(state: &mut AgentState) -> Result<(), String> {
    let effective = compaction::settings::resolve(&state.saved_defaults,
        state.provider_model.as_ref(), &state.compaction_settings)?;
    super::tool_context::validate_model(&state.session, state.provider_model.as_ref())?;
    state.compaction_settings = effective;
    Ok(())
}

pub fn due(state: &AgentState) -> bool {
    due_tokens(state, |entries| compaction::tokens::current(entries, &state.context_messages()))
}

pub fn due_request(state: &AgentState, request: &crate::ai::client::Request) -> bool {
    due_tokens(state, |entries| compaction::tokens::current_request(entries, &state.context_messages(), request))
}

pub(super) fn threshold_tokens(state: &AgentState) -> Option<u64> {
    let model = state.provider_model.as_ref()?;
    if !compaction::settings::active(&state.compaction_settings, Some(model)) {
        return None;
    }
    let window = model["contextWindow"].as_u64()?;
    Some(window.saturating_sub(u64::from(state.compaction_settings.reserve_tokens)))
}

fn due_tokens(state: &AgentState, tokens: impl FnOnce(&[&serde_json::Value]) -> u64) -> bool {
    if state.abort || state.shutdown || state.compacting {
        return false;
    }
    let Some(threshold) = threshold_tokens(state) else {
        return false;
    };
    let entries = state.session.active_entries();
    tokens(&entries) > threshold && compaction::prepare(&entries, &state.compaction_settings).is_ok()
}

pub(super) fn completed_reason(state: &AgentState, message: &Value) -> Option<CompactionReason> {
    if !due(state) {
        return None;
    }
    let overflow = state.provider_model.as_ref().is_some_and(|model| {
        crate::ai::overflow::completed_context_overflow(message, model)
    });
    Some(if overflow { CompactionReason::Overflow } else { CompactionReason::Threshold })
}

pub async fn run(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
) -> Result<(), String> {
    if !due(state) {
        return Ok(());
    }
    run_reason(state, client, commands, output, CompactionReason::Threshold, true).await.map(|_| ())
}

pub(super) async fn run_reason(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    reason: CompactionReason,
    will_continue: bool,
) -> Result<bool, String> {
    run_reason_with_model_role(state, client, commands, output, reason, will_continue, true).await
}

pub(super) async fn run_reason_with_model_role(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    reason: CompactionReason,
    will_continue: bool,
    use_compact_role: bool,
) -> Result<bool, String> {
    if compaction::prepare(&state.session.active_entries(), &state.compaction_settings).is_err() {
        return Ok(false);
    }
    state.compacting = true;
    let result = if emit(
        state,
        commands,
        output,
        EngineEvent::CompactionStart { reason },
    )
    .await
        && !state.abort
    {
        super::compaction::generate_with_model_role(state, client, commands, output, None, reason, use_compact_role).await
    } else {
        Err("Compaction cancelled".into())
    };
    let aborted = state.abort || state.shutdown;
    let succeeded = result.is_ok();
    state.compacting = false;
    state.retrying = false;
    state.retry_attempt = 0;
    let error = if aborted {
        None
    } else {
        result
            .as_ref()
            .err()
            .map(|error| format!("Auto-compaction failed: {error}"))
    };
    let _ = emit(
        state,
        commands,
        output,
        EngineEvent::CompactionEnd {
            reason,
            result: result.ok(),
            aborted,
            will_retry: succeeded && !aborted && will_continue && matches!(reason, CompactionReason::Overflow),
            will_continue: will_continue && !aborted
                && (succeeded || !matches!(reason, CompactionReason::Overflow)),
            error,
        },
    )
    .await;
    if state.abort || state.shutdown {
        Err("aborted".into())
    } else {
        Ok(succeeded)
    }
}
