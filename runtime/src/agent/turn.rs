use super::{
    r#loop::emit,
    state::AgentState,
    types::{EngineCommand, EngineEvent},
};
use crate::ai::client::Client;
use serde_json::{json, Value};
use tokio::sync::mpsc;

pub async fn run(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    resume_queued: bool,
) -> Result<Option<Value>, String> {
    run_with_replay(state,client,commands,output,resume_queued,None).await
}

pub(super) async fn run_with_replay(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    resume_queued: bool,
    replay:Option<Value>,
) -> Result<Option<Value>, String> {
    state.active_fallback=None;
    state.fallback_tried.clear();
    state.provider_model=client.model();
    if state.plan_mode {
        if let Some((provider,id))=super::model_roles::resolve(state,"plan")? {
            state.auth_policy.validate_provider(&provider)?;
            let selected=client.select(&provider,&id)?;
            let model=selected.model().ok_or("plan model unavailable")?;
            state.session.append("model_change",json!({"provider":provider,"modelId":id,"role":"plan"})).map_err(|e|e.to_string())?;
            state.provider_model=Some(model);
            state.active_fallback=Some(selected);
        }
    }
    if !emit(state, commands, output, EngineEvent::Start).await || state.abort {
        return Err("aborted".into());
    }
    if !resume_queued {
        if let Some(message) = state.session.active_messages().last().filter(|message| message["role"] == "user").cloned() {
            if !emit(state, commands, output, EngineEvent::MessageEnd(message)).await || state.abort {
                return Err("aborted".into());
            }
        }
    }
    if let Some(message)=replay {
        let calls=message["content"].as_array().ok_or("invalid retry tool batch")?.iter()
            .filter(|block|block["type"]=="toolCall").cloned().collect();
        if !emit(state,commands,output,EngineEvent::MessageEnd(message)).await||state.abort {return Err("aborted".into());}
        execute_calls(state,commands,output,calls,false).await?;
    }
    let mut overflow_recovered = false;
    let mut first = true;
    loop {
        if first {
            let delivered = inject_queued(state, commands, output, resume_queued, false).await?;
            if resume_queued && !delivered { return Ok(None); }
            super::auto_thinking::resolve(state,commands,output).await?;
            super::session_start::run(state,commands,output).await?;
        }
        super::auto_compaction::refresh(state)?;
        super::turn_budget::refresh(state);
        if first {
            if let Some((model,task))=model_mention(&state.session.active_messages()) {
                let request=json!({"operation":"spawn",
                    "request_id":uuid::Uuid::new_v4().to_string(),"task":task,"model":model});
                super::subagents::execute(state,commands,output,request).await?;
                return Ok(None);
            }
        }
        first = false;
        super::tool_context::refresh(state)?;
        let message = super::overflow::response(state, client, commands, output,
            &mut overflow_recovered).await?;
        record_served_model(state, &message)?;
        super::turn_budget::charge(state,&message);
        state
            .session
            .append_message(message.clone())
            .map_err(|e| e.to_string())?;
        if super::length_recovery::eligible(state, &message) {
            if super::length_recovery::run(state, client, commands, output, message,
                &mut overflow_recovered).await? {
                continue;
            }
            return Ok(None);
        }
        let calls: Vec<_> = message["content"]
            .as_array()
            .expect("assembled content")
            .iter()
            .filter(|block| block["type"] == "toolCall")
            .cloned()
            .collect();
        if calls.is_empty() {
            if let Some(reason) = super::auto_compaction::completed_reason(state, &message) {
                if !emit(state, commands, output, EngineEvent::MessageEnd(message)).await || state.abort {
                    return Err("aborted".into());
                }
                super::auto_compaction::run_reason(state, client, commands, output,
                    reason, false).await?;
                if inject_queued(state, commands, output, true, false).await? {
                    continue;
                }
                return Ok(None);
            }
            let steering = state.queue.pending(ox_queue::Kind::Steering);
            if ox_queue::after_response(steering) == ox_queue::AfterResponse::Settle
                && state.queue.pending(ox_queue::Kind::FollowUp) == 0
            {
                return Ok(Some(message));
            }
            if !emit(state, commands, output, EngineEvent::MessageEnd(message)).await || state.abort
            {
                return Err("aborted".into());
            }
            if inject_queued(state, commands, output, true, false).await? {
                continue;
            }
            return Ok(None);
        }
        let truncated = message["stopReason"] == "length";
        let _ = emit(state, commands, output, EngineEvent::MessageEnd(message)).await;
        execute_calls(state,commands,output,calls,truncated).await?;
        inject_queued(state, commands, output, false, true).await?;
    }
}

async fn execute_calls(state:&mut AgentState,commands:&mut mpsc::Receiver<EngineCommand>,
    output:&mpsc::Sender<EngineEvent>,calls:Vec<Value>,truncated:bool)->Result<(),String> {
    let call_count=calls.len();
    for call in calls {
        let result=if truncated {super::tool_turn::truncated(&call)}
            else {super::tool_turn::run(state,commands,output,&call,call_count).await};
        let entry_id=state.session.append_message(result.clone()).map_err(|error|error.to_string())?;
        super::tool_context::constrain(state,&entry_id,&result,call_count)?;
        if !state.abort&&!state.shutdown {
            let _=emit(state,commands,output,EngineEvent::ToolEnd(result.clone())).await;
            let _=emit(state,commands,output,EngineEvent::MessageEnd(result)).await;
        }
    }
    if state.abort||state.shutdown {Err("aborted".into())} else {Ok(())}
}

fn record_served_model(state: &mut AgentState, message: &Value) -> Result<(),String> {
    use crate::model_identity::SubstitutionTracker;
    if state.served_models.as_ref().is_none_or(|(generation,_)| *generation != state.generation) {
        let mut tracker = SubstitutionTracker::default();
        for prior in state.session.active_messages() {
            if let (Some(provider),Some(model)) = (prior["provider"].as_str(),prior["model"].as_str()) {
                let _=tracker.observe(provider,model,prior["responseModel"].as_str(),prior["upstreamProvider"].as_str());
            }
        }
        state.served_models=Some((state.generation,tracker));
    }
    if let (Some(provider),Some(model)) = (message["provider"].as_str(),message["model"].as_str()) {
        if let Some(fact) = state.served_models.as_mut().unwrap().1.observe(provider,model,
            message["responseModel"].as_str(),message["upstreamProvider"].as_str()) {
            state.session.record_execution("served_model_substitution",json!(fact)).map_err(|e|e.to_string())?;
        }
    }
    if let Some(kind) = message["credentialKind"].as_str() {
        state.session.append("credential_kind",json!({"kind":kind})).map_err(|e|e.to_string())?;
    }
    Ok(())
}

fn model_mention(messages:&[Value])->Option<(String,String)> {
    let message=messages.iter().rev().find(|message|message["role"]=="user")?;
    let text=message["content"].as_str().map(str::to_owned).unwrap_or_else(||message["content"].as_array().into_iter().flatten()
        .filter_map(|block|block["text"].as_str()).collect::<Vec<_>>().join("\n"));
    let text=text.trim_start();
    let (token,task)=text.split_once(char::is_whitespace)?;
    let model=token.strip_prefix('^').filter(|token|token.contains('/'))?;
    if model.len()>512 || task.trim().is_empty() {return None;}
    Some((model.into(),task.trim_start().into()))
}

pub(super) async fn inject_queued(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    allow_follow_up: bool,
    interjection: bool,
) -> Result<bool, String> {
    let count = state.queue.batch_len(allow_follow_up);
    if count == 0 {
        return Ok(false);
    }
    let mut messages = Vec::new();
    for _ in 0..count {
        if let Some(id) = state.queue.next_admission(allow_follow_up) {
            if !super::admission::can_begin(state, id)? { break; }
        }
        let text = state
            .queue
            .next(allow_follow_up)
            .expect("selected queue batch");
        let prompt_text = ox_queue::steering_text(text, if interjection {
            ox_queue::Boundary::AfterTools
        } else {
            ox_queue::Boundary::Turn
        });
        let content = super::queue::prompt_content(
            &prompt_text,
            state.queue.next_images(allow_follow_up),
        );
        let mut message = json!({"role":"user","content":content,
            "authorship":if state.child_limits.is_some(){"machine_context"}else{"human"},
            "timestamp":chrono::Utc::now().timestamp_millis()});
        if let Some(delivery) = state.queue.next_delivery(allow_follow_up) {
            message["agent_delivery"] = json!(delivery);
        }
        if let Some(origin)=state.queue.next_origin(allow_follow_up) {
            message["prompt_origin"]=json!(origin);
            if origin.sender_kind==ox_protocol::prompt::SenderKind::Agent {message["authorship"]=json!("machine_context");}
        }else if state.child_limits.is_none() {
            message["prompt_origin"]=json!({"message_id":uuid::Uuid::new_v4().to_string(),"sender_kind":"human",
                "sender_id":"human:local","session_id":state.session.header["id"]});
        }
        if interjection {
            message["interjection"] = json!(true);
            message["raw_user_query"] = json!(text);
            if message["authorship"] == "human" {
                message["steered"] = json!(true);
                message["phase"] = json!("steered");
            }
        }
        if let Some(id) = state.queue.next_admission(allow_follow_up).map(str::to_owned) {
            let receipt = super::admission::begin(state, &id)?;
            message["admission"] = json!({"admissionId":id,"operationId":receipt["operationId"]});
        }
        state
            .session
            .append_message(message.clone())
            .map_err(|error| error.to_string())?;
        state.queue.consume();
        messages.push(message);
    }
    if messages.is_empty() { return Ok(false); }
    let queue = state.queue.snapshot();
    if !emit_committed(state, commands, output, EngineEvent::Queue(queue)).await {
        return Err("aborted".into());
    }
    for message in messages {
        if !emit_committed(state, commands, output, EngineEvent::MessageEnd(message)).await {
            return Err("aborted".into());
        }
    }
    if state.abort { return Err("aborted".into()); }
    Ok(true)
}

async fn emit_committed(state: &mut AgentState, commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>, event: EngineEvent) -> bool {
    if state.canonical_output {
        if let Err(error)=state.session.capture_event(&event){eprintln!("canonical persistence failed: {error}");state.shutdown=true;return false;}
    }
    let mut final_event=Some(event);
    loop {
        let event=if state.canonical_output {
            state.session.take_canonical_output().map(|bytes|if bytes.is_empty(){EngineEvent::CanonicalReplayEnd}else{EngineEvent::Canonical(bytes)}).or_else(||final_event.take())
        }else{final_event.take()};
        let Some(event)=event else{return true;};
        loop {
        tokio::select! {
            permit = output.reserve() => match permit {
                Ok(permit) => { permit.send(event); break; }
                Err(_) => { state.shutdown = true; return false; }
            },
            command = commands.recv() => {
                super::r#loop::control(state, command);
                if state.shutdown { return false; }
            }
        }
        }
    }
}

