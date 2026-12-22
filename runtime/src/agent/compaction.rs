use super::{
    r#loop::{control, emit},
    state::AgentState,
    types::{CompactionReason, EngineCommand, EngineEvent},
};
use crate::{
    ai::{
        client::{Client, Request},
        summary::Summary,
    },
    session::compaction,
};
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};

pub struct Pending {
    pub instructions: Option<String>,
    pub generation: u64,
    pub reply: oneshot::Sender<Result<Value, String>>,
}

pub fn admit(
    state: &mut AgentState,
    instructions: Option<String>,
    reply: oneshot::Sender<Result<Value, String>>,
) {
    if state.compacting || state.changing || state.pending_compaction.is_some() {
        let _ = reply.send(Err("another session operation is in progress".into()));
        return;
    }
    state.pending_compaction = Some(Pending {
        instructions,
        generation: state.generation,
        reply,
    });
    if state.running {
        state.abort = true;
    }
}

pub fn cancel_pending(state: &mut AgentState, reason: &str) {
    if let Some(pending) = state.pending_compaction.take() {
        let _ = pending.reply.send(Err(reason.into()));
    }
}

pub async fn run_pending(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
) {
    let Some(pending) = state.pending_compaction.take() else {
        return;
    };
    if pending.generation != state.generation {
        let _ = pending
            .reply
            .send(Err("Compaction cancelled by session change".into()));
        return;
    }
    state.running = true;
    state.compacting = true;
    state.abort = false;
    let result =
        if emit(state, commands, output, EngineEvent::CompactionStart { reason: CompactionReason::Manual }).await && !state.abort {
            generate(
                state,
                client,
                commands,
                output,
                pending.instructions.as_deref(),
                CompactionReason::Manual,
            )
            .await
        } else {
            Err("Compaction cancelled".into())
        };
    let aborted = state.abort || state.shutdown;
    state.running = false;
    state.compacting = false;
    state.retrying = false;
    state.retry_attempt = 0;
    if !state.shutdown {
        let error = if aborted {
            None
        } else {
            result
                .as_ref()
                .err()
                .map(|error| format!("Compaction failed: {error}"))
        };
        let _ = emit(
            state,
            commands,
            output,
            EngineEvent::CompactionEnd {
                reason: CompactionReason::Manual,
                result: result.as_ref().ok().cloned(),
                aborted,
                will_retry: false,
                will_continue: false,
                error,
            },
        )
        .await;
    }
    let _ = pending.reply.send(result);
}

pub(super) async fn generate(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    instructions: Option<&str>,
    reason: CompactionReason,
) -> Result<Value, String> {
    generate_with_model_role(state, client, commands, output, instructions, reason, true).await
}

pub(super) async fn generate_with_model_role(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    instructions: Option<&str>,
    reason: CompactionReason,
    use_compact_role: bool,
) -> Result<Value, String> {
    super::provider::validate(&state.session, client)?;
    super::auto_compaction::refresh(state)?;
    super::tool_context::refresh(state)?;
    if client.model().is_none() {
        return Err("No provider model configured for compaction".into());
    }
    let generation = state.generation;
    let role_client=if use_compact_role {
        super::model_roles::resolve(state,"compact")?
            .map(|(provider,id)|client.select(&provider,&id)).transpose()?
    } else { None };
    let preparation =
        compaction::prepare(&state.session.active_entries(), &state.compaction_settings)?;
    let jobs = compaction::prompt::jobs(&preparation, instructions)?;
    let mut summaries = Vec::new();
    for mut request in jobs {
        request.session_id = state.session.header["id"].as_str().map(str::to_owned);
        request.http = state.http;
        request.auth_policy = state.auth_policy.clone();
        request.auth_dispatch = state.auth_dispatch;
        let summary=match &role_client {
            Some(selected)=>summarize(state, selected, commands, output, request, reason).await?,
            None=>summarize(state, client, commands, output, request, reason).await?,
        };
        summaries.push(summary);
    }
    if state.abort || state.shutdown {
        return Err("Compaction cancelled".into());
    }
    if state.generation != generation {
        return Err("session changed while compaction was running".into());
    }
    let mut result = compaction::result::assemble(&preparation, &summaries)?;
    let candidate = json!({"type":"compaction","id":"compaction-preview",
        "summary":result["summary"],"firstKeptEntryId":result["firstKeptEntryId"],
        "systemMessage":result.get("systemMessage"),"tokensBefore":result["tokensBefore"]});
    let mut path = state.session.active_entries();
    path.push(&candidate);
    let tokens_after = crate::session::context::from_entries(path).iter()
        .map(compaction::tokens::estimate).sum::<u64>();
    result["tokensAfter"] = json!(tokens_after);
    result["estimatedTokensAfter"] = json!(tokens_after);
    result["tokensAfterBasis"] = json!("estimated");
    result["method"] = json!("remote");
    if let Some(selected)=&role_client {result["modelRole"]=json!("compact");result["model"]=selected.model().unwrap_or(Value::Null);}
    let entry_id = state
        .session
        .append("compaction", result.clone())
        .map_err(|error| error.to_string())?;
    state.session_start = Some("compact");
    result["entryId"] = json!(entry_id);
    result["sessionGeneration"] = json!(state.generation);
    Ok(result)
}

pub(super) async fn summarize(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    request: Request,
    reason: CompactionReason,
) -> Result<Summary, String> {
    let mut attempt = 0;
    let result = loop {
        let (dispatch, mut receipts) = mpsc::channel(4);
        let task = crate::ai::summary::collect_with_dispatch(client, request.clone(), dispatch);
        tokio::pin!(task);
        let result = loop {
            if state.abort || state.shutdown {
                break Err("Compaction cancelled".into());
            }
            let drain_deadline = super::drain::deadline(state);
            tokio::select! {
                _ = super::drain::wait_deadline(drain_deadline) => super::drain::poll(state),
                result = &mut task => break result,
                Some((receipt, acknowledge)) = receipts.recv() => {
                    if let Err(error) = super::auth_dispatch::record(state, commands, output, receipt, acknowledge).await {
                        break Err(error);
                    }
                }
                command = commands.recv() => {control(state, command);if !super::r#loop::flush_canonical(state,commands,output).await{break Err("compaction output closed".into());}},
                update=state.subagents.updates.recv()=>{if let Some(update)=update{state.subagents.apply(&mut state.session,update)?;if !super::r#loop::flush_canonical(state,commands,output).await{break Err("compaction output closed".into());}}},
            }
        };
        let error = match result {
            Ok(summary) => break Ok(summary),
            Err(error) => error,
        };
        if state.abort
            || state.shutdown
            || !state.retry.enabled
            || !crate::ai::errors::retryable(&error)
        {
            break Err(error);
        }
        attempt += 1;
        state.retrying = true;
        state.retry_attempt = attempt;
        let delay_ms = state.retry.delay(attempt);
        if !emit(
            state,
            commands,
            output,
            EngineEvent::CompactionRetry {
                attempt,
                max_attempts: state.retry.max_retries.min(10),
                delay_ms,
                error,
            },
        )
        .await
            || !super::retry::wait(state, commands, output, delay_ms).await
        {
            break Err("Compaction cancelled".into());
        }
        state.retrying = false;
        if !state.retry.enabled {
            break Err("Compaction retry disabled".into());
        }
        if !emit(state, commands, output, EngineEvent::CompactionRetryAttempt { reason }).await {
            break Err("Compaction cancelled".into());
        }
    };
    state.retrying = false;
    state.retry_attempt = 0;
    if attempt > 0 {
        let _ = emit(state, commands, output, EngineEvent::CompactionRetryEnd).await;
    }
    result
}
