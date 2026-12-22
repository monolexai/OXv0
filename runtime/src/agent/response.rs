use super::{
    r#loop::{control, emit, CAPACITY},
    state::AgentState,
    types::{CompactionReason, EngineCommand, EngineEvent},
};
use crate::ai::{
    client::{Client, Request},
    stream::StreamEvent,
};
use serde_json::{json, Value};
use tokio::sync::mpsc;

pub(super) async fn run(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
) -> Result<Value, String> {
    state.attempt_failure=None;
    super::auto_compaction::refresh(state)?;
    super::tool_context::refresh(state)?;
    let (mut request, leading) = prepare_request(state, commands, output).await?;
    if super::auto_compaction::due_request(state, &request) {
        if super::auto_compaction::run_reason(state, client, commands, output,
            CompactionReason::Threshold, true).await? {
            request.messages.retain(|message| message["role"] == "system");
            request.messages.extend(crate::session::context::to_model(state.context_messages()));
        }
    }
    if !emit(state, commands, output, EngineEvent::MessageStart).await || state.abort {
        return Err(aborted(state, "", ""));
    }
    super::side_question::remember(state, client, &request, leading);
    let message=stream(state, client, commands, output, request).await?;
    if let Some(route)=message.get("cacheRouting") {
        state.session.last_cache_route=route.get("binding").and_then(|v|serde_json::from_value(v.clone()).ok());
        let evidence=json!({"routing":route,"responseId":message.get("responseId"),
            "cacheRead":message.pointer("/usage/cacheRead"),"attribution":message.pointer("/usage/cacheAttribution")});
        if let Err(error)=state.session.record_execution("model_cache_routing",evidence) {eprintln!("cache routing observation: {error}");}
    }
    super::side_question::foreground_done(state,&message);
    Ok(message)
}

fn aborted(state: &mut AgentState, text: &str, thinking: &str) -> String {
    if state.abort && !state.shutdown {
        state.aborted_partial = Some((text.to_owned(), thinking.to_owned()));
    }
    ox_wire::aborted::SETTLED_ERROR.into()
}

pub(super) fn record_abort(state: &mut AgentState) -> Result<(), String> {
    let Some((text, thinking)) = state.aborted_partial.take() else {
        return Ok(());
    };
    let mut message = ox_wire::aborted::message(&text, &thinking, chrono::Utc::now().timestamp_millis());
    let (kind,origin) = if state.pending_compaction.is_some() { ("silent","compaction") }
        else if state.pending.is_some() { ("aborted","session_change") }
        else { ("interrupted","user") };
    message["endKind"] = json!(kind);
    message["abortOrigin"] = json!(origin);
    state.session.append_message(message).map(drop).map_err(|error| error.to_string())
}

pub(super) async fn prepare_request(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
) -> Result<(Request, usize), String> {
    let mut messages = crate::session::context::to_model(state.context_messages());
    let history_len = messages.len();
    if state.plan_mode {
        messages.insert(0,json!({"role":"system","content":"Plan mode is active. Inspect and reason using read-only tools. Record the plan with todo, then save the proposed document with propose_plan. Only the user can approve execution."}));
    }
    if state.turn_budget.limit.is_some() {
        messages.insert(0,json!({"role":"system","content":format!("This turn's output-token budget: {}. Advisory budgets never block a tool; +Nk! blocks a child spawn when exhausted or unmeasured.",state.turn_budget.value())}));
    }
    if let Some(mut prompt) = super::resources::prompt(state, commands, output).await? {
        prompt.push_str(&crate::resources::default_prompt::runtime_identity(state.provider_model.as_ref()));
        let mut message = json!({"role":"system","content":prompt});
        if let Some(model) = state.provider_model.as_ref() {
            let provider = model["provider"].as_str().unwrap_or_default();
            let id = model["id"].as_str().unwrap_or_default();
            if ox_ai::api::openai_codex_responses::base_instruction_role(provider, id) == "developer" {
                message["developerPrefix"] = json!(true);
            }
        }
        messages.insert(0, message);
    }
    let policy=state.effective_tool_policy();
    let mut tools:Vec<_>=crate::tools::executor::definitions().into_iter().filter(|tool|policy.allows(tool["function"]["name"].as_str().unwrap_or(""))).collect();
    if policy.allows("read") { tools.push(super::tool_context::definition()); }
    if state.child_limits.is_none() {
        let snapshot = std::sync::Arc::new(if policy==ox_protocol::canonical::agents::ToolPolicy::Inherit && !crate::resources::clean() && crate::tools::sandbox::Policy::from_env().map_err(|e|e.to_string())?==crate::tools::sandbox::Policy::Off {crate::tools::extensions::Snapshot::load()}else{Default::default()});
        tools.extend(snapshot.definitions());
        state.process_tools = snapshot;
    }
    tools.extend(super::tool_resources::definitions(state, commands, output).await?);
    if !super::tool_turn::refused_by_scope(&policy,state.child_limits.is_none(),"todo")
        && (state.plan_mode || !crate::resources::clean()) {
        tools.extend(super::plan::definitions(state.plan_mode));
    }
    if !super::tool_turn::refused_by_scope(&policy,state.child_limits.is_none(),"agent")
        && !crate::resources::clean() {
        tools.extend(super::subagents::definitions(&state.subagents.scope));
    }
    let mut leading = messages.len() - history_len;
    let mut request = Request {
        session_id: state.session.header["id"].as_str().map(str::to_owned),
        inherited_cache: ox_ai::prompt_cache::InheritedCacheRoute::from_header(&state.session.header),
        auth_policy: state.auth_policy.clone(),
        auth_dispatch: state.auth_dispatch,
        http: state.http,
        websocket: state.transport == "websocket",
        thinking: Some(state.thinking()),
        messages,
        tools,
        max_output_tokens: ox_ai::model_store::preferences::output_limit(&state.saved_defaults,
            state.provider_model.as_ref().and_then(|model| model["provider"].as_str()).unwrap_or(""),
            state.child_limits.as_ref().map(|limits| limits.max_output_tokens)),
        ..Default::default()
    };
    let id = state.session.header["id"].as_str().unwrap_or_default();
    if let Some(basis) = state.session.fork_prompt_basis.as_ref().or_else(||state.session.header["forkPromptBases"].get(id)).and_then(|value| {
        let source = if let Some(basis) = value.get("basis") {
            let cut = value["cut"].as_str();
            let changed = state.session.active_entries().into_iter().rev()
                .take_while(|entry|entry["id"].as_str() != cut)
                .any(|entry|entry["message"]["role"] == "assistant" || entry["type"] == "model_change");
            if changed { return None; }
            basis
        } else { value };
        serde_json::from_value::<super::side_question::Basis>(source.clone()).ok()
    }) {
        basis.restore(state, &mut request, &mut leading);
    }
    Ok((request, leading))
}

async fn stream(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    request: Request,
) -> Result<Value, String> {
    let (tx, mut stream) = mpsc::channel(CAPACITY);
    let task = client.stream(request, tx);
    tokio::pin!(task);
    let mut completed = None;
    let mut done = false;
    let mut closed = false;
    let mut text = String::new();
    let mut thinking = String::new();
    let mut calls = Vec::new();
    let mut argument_previews = std::collections::BTreeMap::<String,String>::new();
    let mut ids = std::collections::HashSet::new();
    let mut metadata = None;
    let mut timing_seen=false;
    let mut deferred = None;
    loop {
        if closed && completed.is_some() {
            break;
        }
        let drain_deadline = super::drain::deadline(state);
        tokio::select! {
            _ = super::drain::wait_deadline(drain_deadline) => super::drain::poll(state),
            update = state.subagents.updates.recv() => {
                if let Some(update)=update {
                    state.subagents.apply(&mut state.session,update)?;
                    if state.canonical_output && !super::r#loop::flush_canonical(state,commands,output).await {return Err("agent output closed".into());}
                }
            }
            command = commands.recv() => {
                control(state, command);
                if state.canonical_output && !super::r#loop::flush_canonical(state,commands,output).await {return Err("agent output closed".into());}
                if state.abort || state.shutdown { return Err(aborted(state, &text, &thinking)); }
            }
            result = &mut task, if completed.is_none() => { completed = Some(result); }
            event = async {if let Some(event)=deferred.take(){Some(event)}else{stream.recv().await}}, if !closed => match event {
                Some(StreamEvent::AuthDispatch { receipt, acknowledge }) => {
                    super::auth_dispatch::record(state, commands, output, receipt, acknowledge).await?;
                }
                Some(StreamEvent::Thinking(delta))=>{
                    let delta=coalesce(delta,true,state.canonical_output,&mut stream,&mut deferred);
                    if done {return Err("thinking after terminal event".into());}
                    thinking.push_str(&delta);
                    if !emit(state,commands,output,EngineEvent::Thinking(delta)).await||state.abort {return Err(aborted(state,&text,&thinking));}
                }
                Some(StreamEvent::Token(delta)) => {
                    let delta=coalesce(delta,false,state.canonical_output,&mut stream,&mut deferred);
                    if done { return Err("token after terminal event".into()); }
                    text.push_str(&delta);
                    if !emit(state, commands, output, EngineEvent::Token(delta)).await || state.abort {
                        return Err(aborted(state, &text, &thinking));
                    }
                }
                Some(StreamEvent::ToolArgument { id, delta }) => {
                    if done || id.is_empty() {return Err("invalid argument preview".into());}
                    let preview=argument_previews.entry(id.clone()).or_default();
                    preview.push_str(&delta);
                    let preview_text=preview.clone();
                    if !emit(state,commands,output,EngineEvent::ToolArgumentPreview{id,text:preview_text}).await || state.abort {
                        return Err(aborted(state,&text,&thinking));
                    }
                }
                Some(StreamEvent::ToolCall { id, name, arguments }) => {
                    if done || id.is_empty() || name.is_empty() || !arguments.is_object() || !ids.insert(id.clone()) {
                        return Err("invalid provider tool call".into());
                    }
                    let call = json!({"type":"toolCall","id":id,"name":name,"arguments":arguments});
                    calls.push(call);
                }
                Some(StreamEvent::RequestTiming(timing))=>{
                    if done||metadata.is_some()||timing_seen{return Err("invalid provider timing ordering".into());}
                    timing_seen=true;
                    if let Some(config)=&state.resources {
                        if let Err(error)=crate::ai::speed::record_in(&config.agent_dir,&timing){eprintln!("Measured speed was not saved: {error}");}
                    }else{
                        crate::ai::speed::record_tier(&timing.provider,&timing.model,timing.tier.as_deref(),timing.ttft_ms,timing.elapsed_ms,timing.tokens);
                    }
                },
                Some(StreamEvent::Metadata(value)) => {
                    if done || metadata.is_some() || !value.is_object() { return Err("invalid provider metadata ordering".into()); }
                    metadata = Some(value);
                }
                Some(StreamEvent::FailureFacts(value)) => {
                    state.attempt_failure=Some(value.clone());
                    if !emit(state,commands,output,EngineEvent::FailureFacts(value)).await {return Err("agent output closed".into());}
                }
                Some(StreamEvent::Done) if !done => done = true,
                Some(StreamEvent::Done) => return Err("duplicate terminal event".into()),
                None => closed = true,
            }
        }
    }
    completed.ok_or("missing provider completion")??;
    if !done {
        return Err("provider stream closed without Done".into());
    }
    let mut content = Vec::new();
    if !thinking.is_empty() {
        content.push(json!({"type":"thinking","thinking":thinking}));
    }
    if !text.is_empty() || calls.is_empty() {
        content.push(json!({"type":"text","text":text}));
    }
    let tool_use = !calls.is_empty();
    let canonical = metadata
        .as_ref()
        .and_then(|metadata| metadata.get("content"))
        .and_then(Value::as_array);
    content.extend(calls);
    if let Some(canonical) = canonical {
        content = canonical.clone();
    }
    let mut message = json!({"role":"assistant","content":content,
        "timestamp":chrono::Utc::now().timestamp_millis(),"stopReason":if tool_use {"toolUse"} else {"stop"}});
    if let Some(metadata) = metadata {
        for field in [
            "api",
            "provider",
            "model",
            "responseId",
            "responseModel",
            "serviceTier",
            "diagnostics",
            "rawStopReason",
            "stopReason",
            "providerUsage",
            "cacheRouting",
            "providerContent",
            "usage",
            "credentialKind",
        ] {
            if let Some(value) = metadata.get(field) {
                message[field] = value.clone();
            }
        }
    }
    Ok(message)
}

fn coalesce(mut text:String,thinking:bool,enabled:bool,stream:&mut mpsc::Receiver<StreamEvent>,deferred:&mut Option<StreamEvent>)->String {
    if !enabled{return text;}
    while text.len()<16*1024 {
        let Ok(event)=stream.try_recv() else{break;};
        let next=match &event {
            StreamEvent::Token(value) if !thinking=>Some(value),
            StreamEvent::Thinking(value) if thinking=>Some(value),
            _=>None,
        };
        if let Some(next)=next.filter(|next|text.len()+next.len()<=16*1024){text.push_str(next);}
        else{*deferred=Some(event);break;}
    }
    text
}

