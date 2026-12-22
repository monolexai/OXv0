use super::{
    r#loop::{control, emit, flush_canonical, CAPACITY},
    state::AgentState,
    types::{EngineCommand, EngineEvent},
};
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};

const MAX_OUTPUT: usize = 256 * 1024;

pub(super) fn refused_by_scope(policy: &ox_protocol::canonical::agents::ToolPolicy, root: bool, name: &str) -> bool {
    use ox_protocol::canonical::agents::ToolPolicy;
    if name == "agent" { return *policy != ToolPolicy::Inherit; }
    if name == "request_user_input" { return !root && *policy==ToolPolicy::None; }
    if matches!(name,"todo"|"propose_plan") {
        return *policy==ToolPolicy::None || !root && *policy!=ToolPolicy::Inherit;
    }
    if name == "read_tool_result" { return !policy.allows("read"); }
    if crate::tools::pty::is_tool(name) { return !(root && policy.allows("bash")); }
    if name.starts_with("mcp_") { return !(root && *policy == ToolPolicy::Inherit); }
    if name.starts_with("ext_") { return !(root && *policy == ToolPolicy::Inherit); }
    ToolPolicy::Inherit.allows(name) && !policy.allows(name)
}

pub fn truncated(call: &Value) -> Value {
    let started = std::time::Instant::now();
    let mut result = message(call, &format!("OX skipped \"{}\" because the output limit may have cut off its arguments. Retry with the full argument list.", call["name"].as_str().unwrap_or("unknown")), true, Value::Null);
    stamp_duration(&mut result, started, false);
    result
}

fn stamp_duration(result: &mut Value, started: std::time::Instant, execution_started: bool) {
    let elapsed = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
    result["durationMs"] = json!(elapsed);
    if !result["details"].is_object() {
        let original = result["details"].take();
        result["details"] = if original.is_null() { json!({}) } else { json!({"toolDetails":original}) };
    }
    result["details"]["durationMs"] = json!(elapsed);
    result["details"]["durationBasis"] = json!(if execution_started { "tool_turn" } else { "nonexecution_result" });
    result["details"]["executionStarted"] = json!(execution_started);
    if !execution_started { result["details"]["outcome"] = json!("not_executed"); }
}

pub async fn run(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    call: &Value,
    batch_calls: usize,
) -> Value {
    let admitted = std::time::Instant::now();
    let mut started = None;
    let mut result = run_inner(state, commands, output, call, batch_calls, &mut started).await;
    stamp_duration(&mut result, started.unwrap_or(admitted), started.is_some());
    result
}

async fn run_inner(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    call: &Value,
    batch_calls: usize,
    started: &mut Option<std::time::Instant>,
) -> Value {
    if state.abort || state.shutdown {
        return message(call, "Tool execution aborted", true, Value::Null);
    }
    let name=call["name"].as_str().unwrap_or("");
    if refused_by_scope(&state.effective_tool_policy(), state.child_limits.is_none(), name) {
        return message(call,"Tool refused by child authority scope",true,Value::Null);
    }
    if let Some(said) = ox_ai::tool_arguments::unreadable(&call["arguments"]) {
        return message(call,&said,true,Value::Null);
    }
    let effect_id = if call["name"] != "agent" && !matches!(name,"request_user_input"|"todo"|"propose_plan") {
        match super::execution::admit(state,commands,output,call["name"].as_str().unwrap_or(""),&call["arguments"]).await {
            Ok(id)=>Some(id), Err(error)=>return message(call,&error,true,Value::Null),
        }
    } else {None};
    if !emit(
        state,
        commands,
        output,
        EngineEvent::ToolStart(call.clone()),
    )
    .await
        || state.abort
    {
        return message(call, "Tool execution aborted", true, Value::Null);
    }
    while !state.session.saved() && !state.abort && !state.shutdown {
        if state.canonical_output { let _ = flush_canonical(state, commands, output).await; }
        tokio::select! {
            command = commands.recv() => control(state, command),
            () = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
        }
    }
    if state.abort || state.shutdown {
        return message(call, "Tool execution aborted", true, Value::Null);
    }
    *started = Some(std::time::Instant::now());
    if matches!(name,"todo"|"propose_plan") {
        return match super::plan::tool(state,commands,output,name,&call["arguments"]).await {
            Ok(result)=>message(call,&result.to_string(),false,result),
            Err(error)=>message(call,&error,true,Value::Null),
        };
    }
    if name == "read_tool_result" {
        let quota = super::tool_context::batch_bytes(state.provider_model.as_ref()) / batch_calls.max(1);
        let (result, failed) = match super::tool_context::read(&state.session, &call["arguments"], quota.saturating_sub(160)) {
            Ok(page) => {
                let text = format!("Content JSON {}..{}/{}; eof={}; nextOffset={}\n{}",
                    page["offset"], page["nextOffset"], page["totalBytes"], page["eof"], page["nextOffset"], page["content"].as_str().unwrap_or(""));
                (message(call, &text, false, page), false)
            }
            Err(error) => (message(call, &error, true, Value::Null), true),
        };
        if let Some(id) = effect_id {
            if crate::tools::sandbox::Policy::from_env().is_ok_and(|policy| policy != crate::tools::sandbox::Policy::Off) {
                if let Err(error) = state.session.record_execution("execution_completed",
                    json!({"schema":"ox.execution.v1","id":id,"is_error":failed})) {
                    state.shutdown = true;
                    return message(call, &error.to_string(), true, Value::Null);
                }
            }
        }
        return result;
    }
    if name == "request_user_input" {
        return match super::user_input::run(state, commands, output, call).await {
            Ok(value) => message(call, &value.to_string(), false, value),
            Err(error) => message(call, &error, true, Value::Null),
        };
    }
    if call["name"] == "agent" {
        let request=match super::subagents::model_request(call["arguments"].clone()){Ok(request)=>request,Err(error)=>return message(call,&error,true,Value::Null)};
        return match super::subagents::execute(state, commands, output, request).await {
            Ok(value) => message(call, &value.to_string(), false, value),
            Err(error) => message(call, &error, true, Value::Null),
        };
    }
    let (tx, mut chunks) = mpsc::channel(CAPACITY);
    let image_model = state.provider_model.clone();
    let (cancel, signal) = watch::channel(false);
    let (hooks_tx, mut hooks_rx) = mpsc::channel(16);
    let call_id = call["id"].as_str().map(str::to_owned);
    let sandbox = match crate::tools::sandbox::Policy::from_env() {
        Ok(policy) => policy,
        Err(error) => return message(call, &error.to_string(), true, Value::Null),
    };
    let runtime_tools = crate::tools::executor::RuntimeTools {
        pty: state.pty_tools.clone(),
        pty_admission: effect_id.as_ref().map(|id| crate::tools::pty::Admission {
            sandbox,
            operation_id: id.clone(),
        }),
        mcp: state.mcp_tools.clone(),
    };
    let mut tool_arguments = call["arguments"].clone();
    if let Some(object) = tool_arguments.as_object_mut() {
        object.remove("_ox_checkpoint");
        if matches!(call["name"].as_str(), Some("write" | "edit")) {
            let user = state.session.active_entries().into_iter().rev()
                .find(|entry| entry["type"] == "message" && entry["message"]["role"] == "user")
                .and_then(|entry| entry["id"].as_str()).map(str::to_owned);
            if let Some(user) = user {
                object.insert("_ox_checkpoint".into(), json!({"session":state.session.header["id"], "user":user,"call":call["id"]}));
            }
        }
    }
    let mutation = super::diagnostics::mutation(state, call);
    let execution = crate::tools::executor::execute_runtime_observed(
        call["name"].as_str().unwrap().into(),
        tool_arguments,
        state.cwd.clone(),
        tx,
        signal,
        state.session.header["id"].as_str().map(str::to_owned),
        std::sync::Arc::clone(&state.process_tools),
        call_id,
        Some(hooks_tx),
        runtime_tools,
    );
    let image_cancel = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let worker_cancel = image_cancel.clone();
    let task = async move {
        let mut result = execution.await;
        let mut image_error = None;
        if let Ok(result) = &mut result {
            if !result.cancelled && !result.timed_out && !result.images.is_empty() {
                let images = std::mem::take(&mut result.images);
                let normalized = super::image_admission::normalize_owned(
                    String::new(), images, image_model, worker_cancel,
                ).await;
                match normalized {
                    Ok(images) => result.images = images,
                    Err(reason) => image_error = Some(reason),
                }
            }
        }
        (result, image_error)
    };
    tokio::pin!(task);
    let mut finished = None;
    let mut closed = false;
    let mut hooks_closed = false;
    let mut text = String::new();
    let mut truncated = false;
    let whole = call["name"].as_str().is_some_and(|name| name.starts_with("mcp_"));
    while !closed || !hooks_closed || finished.is_none() {
        if state.abort || state.shutdown {
            image_cancel.store(true, std::sync::atomic::Ordering::Relaxed);
        }
        let drain_deadline = super::drain::deadline(state);
        tokio::select! {
            _ = super::drain::wait_deadline(drain_deadline) => super::drain::poll(state),
            update = state.subagents.updates.recv() => {
                if let Some(update)=update {
                    if state.subagents.apply(&mut state.session,update).is_err() {state.shutdown=true;let _=cancel.send(true);}
                    else if state.canonical_output && !super::r#loop::flush_canonical(state,commands,output).await {let _=cancel.send(true);}
                }
            }
            command = commands.recv(), if !state.shutdown => {
                control(state, command);
                if state.canonical_output && !super::r#loop::flush_canonical(state,commands,output).await {let _=cancel.send(true);}
                if state.abort || state.shutdown { let _ = cancel.send(true); }
            }
            hook = hooks_rx.recv(), if !hooks_closed => {
                match hook {
                    None => hooks_closed = true,
                    Some(obs) => {
                        if state.abort || state.shutdown { continue; }
                        if !emit(state, commands, output, EngineEvent::Hook(obs)).await {
                            let _ = cancel.send(true);
                        }
                    }
                }
            }
            result = &mut task, if finished.is_none() => finished = Some(result),
            chunk = chunks.recv(), if !closed => match chunk {
                None => closed = true,
                Some(bytes) => {
                    let chunk = String::from_utf8_lossy(&bytes);
                    let available = if whole { chunk.len() } else { MAX_OUTPUT.saturating_sub(text.len()) };
                    let mut end = chunk.len().min(available);
                    while !chunk.is_char_boundary(end) { end -= 1; }
                    if end < chunk.len() { truncated = true; }
                    let delta = &chunk[..end];
                    text.push_str(delta);
                    if !state.abort && !state.shutdown && !delta.is_empty() && !emit(state, commands, output, EngineEvent::ToolDelta {
                        id:call["id"].as_str().unwrap().into(), delta:delta.into(),
                    }).await { let _ = cancel.send(true); }
                }
            }
        }
    }
    if truncated {
        text.push_str("\n[Tool output truncated at 256 KiB]");
    }
    let mut images = Vec::new();
    let mut uncertain=false;
    let (finished, image_error) = finished.expect("joined tool and image worker");
    let (mut error, details) = match finished {
        Ok(result) => {
            if !result.cancelled && !result.timed_out {
                images = result.images;
            }
            if result.cancelled {
                text.push_str("\nTool execution aborted");
            }
            if result.timed_out {
                text.push_str("\nTool execution timed out");
            }
            let details = if call["name"] == "bash" {
                json!({"exitCode":result.exit_code,"cancelled":result.cancelled,"timedOut":result.timed_out,"truncated":truncated,"tool":result.details})
            } else {
                result.details
            };
            (result.cancelled || result.timed_out || result.exit_code != Some(0), details)
        }
        Err(error) => {
            text.push_str(&error.to_string());
            uncertain=error.downcast_ref::<crate::tools::worker::Uncertain>().is_some()
                || error.downcast_ref::<crate::tools::mcp::Uncertain>().is_some();
            if uncertain {
                state.abort=true;
                if state.session.mark_tool_uncertain(call["id"].as_str().unwrap_or("")).is_err(){state.shutdown=true;}
            }
            let details = if let Some(mcp) = error.downcast_ref::<crate::tools::mcp::Uncertain>() {
                json!({"outcome":"uncertain","mcp":mcp.details})
            } else if uncertain { json!({"outcome":"uncertain"}) } else { Value::Null };
            (true, details)
        }
    };
    if let Some(reason) = image_error {
        text.push_str(&format!("\nImage admission failed: {reason}"));
        error = true;
    }
    if !images.is_empty() && (state.abort || state.shutdown) {
        images.clear();
        text.push_str("\nImage admission failed: image normalization cancelled");
        error = true;
    }
    if !images.is_empty() {
        if let Err(reason) = crate::ai::image::validate_prompt(&text, &images) {
            images.clear();
            text.push_str(&format!("\nImage admission failed: {reason}"));
            error = true;
        }
    }
    let mut result = message(call, &text, error, details);
    super::diagnostics::after_edit(state, commands, output, call, mutation, &mut result).await;
    if let Some(id)=effect_id {
        if crate::tools::sandbox::Policy::from_env().is_ok_and(|p|p!=crate::tools::sandbox::Policy::Off) {
            if let Err(error)=state.session.record_execution(if uncertain{"execution_uncertain"}else{"execution_completed"},json!({"schema":"ox.execution.v1","id":id,"is_error":error})) {
                state.shutdown=true;return message(call,&error.to_string(),true,Value::Null);
            }
        }
    }
    result["content"].as_array_mut().unwrap().extend(images);
    result
}

fn message(call: &Value, text: &str, error: bool, details: Value) -> Value {
    json!({"role":"toolResult","toolCallId":call["id"],"toolName":call["name"],
        "content":[{"type":"text","text":text}],"isError":error,"details":details,
        "timestamp":chrono::Utc::now().timestamp_millis()})
}

