use super::{
    r#loop::{control, emit},
    state::AgentState,
    types::{EngineCommand, EngineEvent},
};
use crate::ai::client::Client;
use serde_json::Value;
use tokio::sync::mpsc;

pub(crate) fn manual_admission(state: &AgentState) -> Result<(),String> {
    manual_plan(state).map(|_|())
}

struct ManualPlan {
    omit:Vec<String>,
    replay:Option<Value>,
}

fn manual_plan(state:&AgentState)->Result<ManualPlan,String> {
    if state.session.uncertain_tools() {
        return Ok(ManualPlan{omit:Vec::new(),replay:None});
    }
    let selected=crate::session::context::select_entries(state.session.active_entries(),&[]);
    let entries=crate::session::context::materialize_entries(&selected);
    let messages:Vec<_>=entries.iter().filter(|entry|entry["type"]=="message").collect();
    let index=messages.iter().rposition(|entry|entry["message"]["role"]!="toolResult")
        .ok_or("no failed turn to retry")?;
    let assistant=&messages[index]["message"];
    if assistant["role"]!="assistant" {return Err("the latest turn is not a retryable terminal attempt".into());}
    if assistant["endKind"]=="silent" {return Err("an internal silent transition is not a manual retry target".into());}
    let source=messages[index]["id"].as_str().ok_or("failed assistant identity missing")?;
    let results=&messages[index+1..];
    let calls:Vec<_>=assistant["content"].as_array().into_iter().flatten()
        .filter(|block|block["type"]=="toolCall").cloned().collect();
    let mut ids=std::collections::HashSet::new();
    for call in &calls {
        let id=call["id"].as_str().filter(|id|!id.is_empty()).ok_or("failed tool call identity missing")?;
        if !ids.insert(id) {return Err("failed tool batch has ambiguous call identities".into());}
    }
    let mut paired=std::collections::HashSet::new();
    for entry in results {
        let result=&entry["message"];
        let id=result["toolCallId"].as_str().ok_or("failed tool result identity missing")?;
        if !ids.contains(id)||!paired.insert(id) {return Err("failed tool batch is not exactly paired".into());}
        if result["details"]["outcome"]=="uncertain"||result["details"]["cancelled"]==true||result["details"]["timedOut"]==true {
            return Ok(ManualPlan{omit:Vec::new(),replay:None});
        }
    }
    let synthetic=results.iter().all(|entry|entry["message"]["details"]["outcome"]=="not_executed"
        ||entry["message"]["details"]["executionStarted"]==false);
    let failed=matches!(assistant["stopReason"].as_str(),Some("error"|"aborted"|"length"));
    let mut omit=vec![source.to_owned()];
    for entry in results {omit.push(entry["id"].as_str().ok_or("failed result record identity missing")?.to_owned());}
    if failed&&synthetic {
        if state.session.entries().iter().any(|entry|entry["message"]["role"]=="toolResult"
            &&entry["message"]["toolCallId"].as_str().is_some_and(|id|ids.contains(id))
            &&entry["message"]["details"]["outcome"]!="not_executed"
            &&entry["message"]["details"]["executionStarted"]!=false) {
            return Ok(ManualPlan{omit:Vec::new(),replay:None});
        }
        return Ok(ManualPlan{omit,replay:None});
    }
    if failed {
        return Ok(ManualPlan{omit:Vec::new(),replay:None});
    }
    if calls.is_empty() {
        return Ok(ManualPlan{omit:vec![source.to_owned()],replay:None});
    }
    if paired.len()!=calls.len()||!results.iter().all(|entry|entry["message"]["isError"]==true) {
        return Ok(ManualPlan{omit:Vec::new(),replay:None});
    }
    let mut content=Vec::new();
    for block in assistant["content"].as_array().into_iter().flatten() {
        if block["type"]=="text" {content.push(block.clone());}
        else if block["type"]=="toolCall" {
            let mut call=block.clone();
            call["id"]=serde_json::json!(uuid::Uuid::new_v4().to_string());
            content.push(call);
        }
    }
    Ok(ManualPlan{omit,replay:Some(serde_json::json!({"role":"assistant","content":content,
        "stopReason":"toolUse","manualToolReplayOf":source,
        "timestamp":chrono::Utc::now().timestamp_millis()}))})
}

pub(crate) fn recover_manual(state:&mut AgentState)->Result<Option<Value>,String> {
    let plan=manual_plan(state)?;
    state.session.omit_context_entries(&plan.omit).map_err(|error|error.to_string())?;
    if let Some(message)=&plan.replay {state.session.append_message(message.clone()).map_err(|error|error.to_string())?;}
    state.retry_attempt=0;
    state.retrying=false;
    Ok(plan.replay)
}

pub struct Policy {
    pub enabled: bool,
    pub max_retries: u32,
    pub base_delay_ms: u64,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            enabled: true,
            max_retries: 3,
            base_delay_ms: 2000,
        }
    }
}

impl Policy {
    pub(super) fn delay(&self, attempt: u32) -> u64 {
        self.base_delay_ms
            .saturating_mul(1u64 << attempt.saturating_sub(1).min(10))
            .min(60_000)
    }
}

pub async fn run(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
) -> Result<Value, String> {
    let mut attempt = 0;
    loop {
        if super::auto_compaction::due(state) {
            try_fallback(state, client, true)?;
        }
        let fallback=state.active_fallback.take();
        let response=match &fallback {
            Some(selected)=>super::response::run(state,selected,commands,output).await,
            None=>super::response::run(state,client,commands,output).await,
        };
        state.active_fallback=fallback;
        let error = match response {
            Ok(message) => {
                finish(state, commands, output, attempt, None).await;
                if state.abort || state.shutdown {
                    return Err("aborted".into());
                }
                return Ok(message);
            }
            Err(error) => error,
        };
        if !state.abort && !state.shutdown && state.attempt_failure.as_ref().is_some_and(|facts|facts["retryable"]==true)
            && try_fallback(state,client,false)? {continue;}
        if state.abort
            || state.shutdown
            || !state.retry.enabled
            || !crate::ai::errors::retryable(&error)
        {
            finish(state, commands, output, attempt, Some(error.clone())).await;
            return Err(error);
        }
        attempt += 1;
        state.retry_attempt = attempt;
        state.retrying = true;
        let delay_ms = state.retry.delay(attempt);
        if !emit(
            state,
            commands,
            output,
            EngineEvent::RetryStart {
                attempt,
                max_attempts: state.retry.max_retries.min(10),
                delay_ms,
                error: error.clone(),
            },
        )
        .await
            || !wait(state, commands, output, delay_ms).await
        {
            finish(
                state,
                commands,
                output,
                attempt,
                Some("Retry cancelled".into()),
            )
            .await;
            return Err("aborted".into());
        }
        state.retrying = false;
        if !state.retry.enabled {
            finish(
                state,
                commands,
                output,
                attempt,
                Some("Retry disabled".into()),
            )
            .await;
            return Err(error);
        }
    }
}

pub(crate) fn try_fallback(state:&mut AgentState,client:&impl Client,promotion:bool)->Result<bool,String> {
    if state.session.uncertain_tools() {return Ok(false);}
    let Some(original)=client.model() else{return Ok(false);};
    let origin=format!("{}/{}",original["provider"].as_str().unwrap_or(""),original["id"].as_str().unwrap_or(""));
    state.fallback_tried.insert(origin.clone());
    let candidates:Vec<String>=if promotion {
        state.provider_model.as_ref().and_then(|model|model["promotesTo"].as_str()).map(str::to_owned).into_iter().collect()
    } else {
        state.saved_defaults["fallbackChains"][&origin].as_array().into_iter().flatten()
            .filter_map(Value::as_str).map(str::to_owned).collect()
    };
    for candidate in candidates {
        if !state.fallback_tried.insert(candidate.clone()){continue;}
        let Some((provider,id))=candidate.split_once('/') else{continue;};
        if state.auth_policy.validate_provider(provider).is_err(){continue;}
        let Ok(selected)=client.select(provider,id) else{continue;};
        let Some(model)=selected.model() else{continue;};
        if model["provider"]!=provider || model["id"]!=id {continue;}
        if promotion {
            let before=state.provider_model.as_ref().and_then(|model|model["contextWindow"].as_u64());
            if !before.zip(model["contextWindow"].as_u64()).is_some_and(|(old,new)|new>old){continue;}
        }
        state.session.append("model_change",serde_json::json!({"provider":provider,"modelId":id,
            "role":"fallback","reason":if promotion {"context_promotion"} else {"retryable_failure"}})).map_err(|e|e.to_string())?;
        state.provider_model=Some(model);
        state.active_fallback=Some(selected);
        return Ok(true);
    }
    Ok(false)
}

pub(super) async fn wait(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    milliseconds: u64,
) -> bool {
    let sleep = tokio::time::sleep(std::time::Duration::from_millis(milliseconds));
    tokio::pin!(sleep);
    loop {
        if state.abort || state.shutdown {
            return false;
        }
        let drain_deadline = super::drain::deadline(state);
        tokio::select! {
            _ = super::drain::wait_deadline(drain_deadline) => super::drain::poll(state),
            _ = &mut sleep => return true,
            command = commands.recv() => {control(state, command);if !super::r#loop::flush_canonical(state,commands,output).await{return false;}},
            update=state.subagents.updates.recv()=>{if let Some(update)=update{if state.subagents.apply(&mut state.session,update).is_err()||!super::r#loop::flush_canonical(state,commands,output).await{return false;}}},
        }
    }
}

async fn finish(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    attempt: u32,
    error: Option<String>,
) {
    state.retrying = false;
    state.retry_attempt = 0;
    if attempt > 0 {
        let _ = emit(
            state,
            commands,
            output,
            EngineEvent::RetryEnd { attempt, error },
        )
        .await;
    }
}
