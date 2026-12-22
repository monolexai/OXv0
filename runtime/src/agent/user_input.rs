use super::{state::AgentState, types::{EngineCommand, EngineEvent}};
use ox_protocol::management::{self as m, response_form::{FORM_SCHEMA, Response, ResponseForm, Question}};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::sync::mpsc;

const SCHEMA: &str = "ox.human_input.v1";

pub(crate) struct Pending {
    pub attention: m::Attention,
    generation: u64,
    response: Option<Response>,
    unrouted: Option<String>,
}

#[derive(Deserialize)]
struct Arguments {
    questions: Vec<Question>,
    #[serde(default = "default_timeout")]
    timeout_ms: u64,
}
fn default_timeout() -> u64 { 120_000 }
fn now() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis().min(u64::MAX as u128) as u64) }

pub(crate) fn definition() -> Value {
    let choices = json!({"type":"object","additionalProperties":false,"required":["kind","options","multiple"],"properties":{"kind":{"const":"choices"},"multiple":{"type":"boolean"},"options":{"type":"array","minItems":1,"maxItems":16,"items":{"type":"object","additionalProperties":false,"required":["id","label"],"properties":{"id":{"type":"string"},"label":{"type":"string","maxLength":512}}}}}});
    let text = json!({"type":"object","additionalProperties":false,"required":["kind","secret","max_chars"],"properties":{"kind":{"const":"text"},"secret":{"const":false},"max_chars":{"type":"integer","minimum":1,"maximum":4096}}});
    let function = json!({"name":"request_user_input","description":"Ask the human one bounded form containing up to eight questions. Waits for explicit answers or refusal. Child requests route through the parent owner. Do not request secrets. No default is selected. IDs must be unique within this request.","parameters":{
        "type":"object","additionalProperties":false,"required":["questions"],"properties":{
            "timeout_ms":{"type":"integer","minimum":1000,"maximum":120000},
            "questions":{"type":"array","minItems":1,"maxItems":8,"items":{"type":"object","additionalProperties":false,"required":["id","prompt","required","input"],"properties":{
                "id":{"type":"string"},"prompt":{"type":"string","maxLength":512},"required":{"type":"boolean"},
                "input":{"oneOf":[choices,text]}
            }}}
        }}});
    json!({"type":"function","function":function})
}

fn reject(action: &m::Action, message: &str) -> m::Receipt {
    m::Receipt { target: action.target.clone(), action: action.action, outcome: m::Outcome::Rejected,
        message: message.into(), owner_receipt: None }
}

pub(crate) fn act(state: &mut AgentState, action: &m::Action) -> m::Receipt {
    match respond(state, action) { Ok(receipt) => receipt, Err(error) => reject(action, &error) }
}

fn respond(state: &mut AgentState, action: &m::Action) -> Result<m::Receipt, String> {
    let response = Response::decode(action.text.as_deref().ok_or("structured response required")?)?;
    let captured = action.attention.as_ref().ok_or("captured question request required")?;
    if captured.request_id != response.request_id || captured.target != action.target {
        return Err("foreign human input request".into());
    }
    let snapshot = super::management::observe(state, m::Query::Detail { target: action.target.clone(), cursor: None })?;
    let retained = state.session.entries().iter().rev().find(|entry| entry["schema"] == SCHEMA
        && entry["type"] == "human_input_answered"
        && (entry["action"]["requestId"] == action.request_id.as_str()
            || entry["action"]["attention"]["requestId"] == captured.request_id.as_str()));
    if let Some(entry) = retained {
        let original: m::Action = serde_json::from_value(entry["action"].clone())
            .map_err(|_| "retained human input answer is unreadable; its original outcome is unavailable")?;
        if original != *action { return Err("human input response conflicts with retained answer".into()); }
        return serde_json::from_value(entry["receipt"].clone())
            .map_err(|_| "retained human input receipt is unreadable; its original outcome is unavailable".into());
    }
    let row = snapshot.tasks.first().ok_or("human input target absent")?;
    if row.parent.is_some() || action.expected_generation != row.generation || action.expected_turn_id != row.turn_id
        || captured.turn_id != row.turn_id {
        return Err("stale human input owner or attempt".into());
    }
    let pending = state.pending_user_input.as_ref().ok_or("human input request is resolved or owner restarted")?;
    if pending.attention != *captured || pending.generation != state.generation || pending.response.is_some() || pending.unrouted.is_some()
        || state.abort || state.shutdown || state.changing {
        return Err("stale, cancelled or resolved human input request".into());
    }
    captured.response_form.as_ref().ok_or("human input form missing")?.validate_response(&response, now())?;
    let receipt = m::Receipt { target: action.target.clone(), action: action.action, outcome: m::Outcome::Accepted,
        message: "Human response durably accepted; tool consumption is a separate outcome".into(),
        owner_receipt: Some(json!({"requestId":response.request_id,"responseId":response.response_id,"state":"accepted"}).to_string()) };
    state.session.append("human_input_answered", json!({"schema":SCHEMA,"action":action,"receipt":receipt}))
        .map_err(|error| error.to_string())?;
    state.pending_user_input.as_mut().ok_or("human input owner missing")?.response = Some(response);
    Ok(receipt)
}

pub(crate) async fn run(state: &mut AgentState, commands: &mut mpsc::Receiver<EngineCommand>, output: &mpsc::Sender<EngineEvent>, call: &Value) -> Result<Value, String> {
    if state.child_limits.is_some() && state.effective_tool_policy()==ox_protocol::canonical::agents::ToolPolicy::None { return Err("child authority does not admit human input".into()); }
    if state.pending_user_input.is_some() { return Err("human input request already pending".into()); }
    let args: Arguments = serde_json::from_value(call["arguments"].clone()).map_err(|_| "invalid human input arguments")?;
    if !(1000..=120_000).contains(&args.timeout_ms) { return Err("human input timeout must be 1000..120000 ms".into()); }
    let form = ResponseForm { schema: FORM_SCHEMA.into(), request_id: uuid::Uuid::new_v4().to_string(),
        expires_at_ms: now().checked_add(args.timeout_ms).ok_or("human input clock overflow")?, questions: args.questions };
    form.validate()?;
    if serde_json::to_vec(&form).map_or(true, |bytes| bytes.len() > 32 * 1024) {
        return Err("human input form exceeds 32 KiB management binding budget".into());
    }
    let row = super::management::root(state);
    let attention = m::Attention { target: row.target, request_id: form.request_id.clone(),
        connection_id: state.management_incarnation.clone(), turn_id: row.turn_id.clone(),
        kind: "human_input".into(), preview: "Human answers required".into(), response_form: Some(form.clone()) };
    state.session.append("human_input_requested", json!({"schema":SCHEMA,"attention":attention,
        "callId":call["id"],"generation":state.generation})) .map_err(|error| error.to_string())?;
    if state.child_limits.is_some() {
        let envelope = super::human_routes::Envelope { session: state.session.header["id"].as_str().ok_or("child session identity missing")?.into(),
            attempt: state.subagents.scope.attempt.clone(), form: form.clone(), depth: 0,
            reply: json!({"attempt":state.subagents.scope.attempt,"requestId":form.request_id,
                "expectedGeneration":row.generation,"expectedTurnId":row.turn_id}) };
        state.session.record_execution(super::human_routes::REQUEST, json!({"schema":super::human_routes::SCHEMA,"envelope":envelope}))
            .map_err(|error| error.to_string())?;
    }
    state.pending_user_input = Some(Pending { attention, generation: state.generation, response: None, unrouted: None });
    let result = wait(state, commands, output, args.timeout_ms).await;
    state.pending_user_input = None;
    let status = match &result { Ok(value) if value["kind"] == "refuse" => "refused", Ok(_) => "consumed",
        Err(error) if error == "human input request expired" => "expired",
        Err(error) if error.starts_with(UNROUTED) => "unrouted", Err(_) => "cancelled" };
    state.session.append("human_input_finished", json!({"schema":SCHEMA,"requestId":form.request_id,"state":status,"reason":result.as_ref().err()}))
        .map_err(|error| error.to_string())?;
    if state.child_limits.is_some() {
        state.session.record_execution(super::human_routes::FINISH, json!({"schema":super::human_routes::SCHEMA,
            "request_id":form.request_id,"state":status})).map_err(|error| error.to_string())?;
    }
    let _ = super::r#loop::flush_canonical(state, commands, output).await;
    result
}

const UNROUTED: &str = "human input unrouted";

pub(crate) fn from_parent(state: &mut AgentState, request: Value) -> Result<Value, String> {
    if state.child_limits.is_none() { return Err("human reply requires a native child owner".into()); }
    if serde_json::to_vec(&request).map_or(true, |bytes| bytes.len() > 64 * 1024) { return Err("child human reply exceeds 64 KiB".into()); }
    if let Some(id) = request["unrouted"].as_str() {
        let reason: String = request["reason"].as_str().unwrap_or("parent refused the route").chars().take(512).collect();
        if state.subagents.human_inputs.pending.contains_key(id) { return state.subagents.unroute_input(&mut state.session, id, &reason); }
        let pending = state.pending_user_input.as_mut().filter(|p| p.attention.request_id == id && p.response.is_none())
            .ok_or("no pending human input with this ID")?;
        pending.unrouted = Some(reason);
        return Ok(json!({"state":"unrouted","request_id":id}));
    }
    let binding = &request["binding"];
    if binding["routeId"].is_string() { return state.subagents.forward_input(&mut state.session, &request, None); }
    let response = Response::decode(&request["response"].to_string())?;
    let requested = state.session.entries().iter().rev()
        .find(|entry| entry["schema"] == SCHEMA && entry["type"] == "human_input_requested" && entry["attention"]["requestId"] == response.request_id.as_str())
        .ok_or("unknown child human input request")?;
    let attention: m::Attention = serde_json::from_value(requested["attention"].clone()).map_err(|_| "invalid retained human input request")?;
    let expected = |key: &str| binding[key].as_str().map(str::to_owned);
    let action = m::Action { request_id: response.response_id.clone(), target: attention.target.clone(), action: m::ActionKind::Respond,
        expected_generation: expected("expectedGeneration"), expected_turn_id: expected("expectedTurnId"),
        target_operation_id: None, continuation: None, attention: Some(attention), text: Some(response.encode()?), role: None };
    let receipt = act(state, &action);
    if receipt.outcome == m::Outcome::Rejected { return Err(receipt.message); }
    serde_json::to_value(receipt).map_err(|error| error.to_string())
}

async fn wait(state: &mut AgentState, commands: &mut mpsc::Receiver<EngineCommand>, output: &mpsc::Sender<EngineEvent>, timeout_ms: u64) -> Result<Value, String> {
    let generation = state.generation;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(timeout_ms);
    loop {
        if !super::r#loop::flush_canonical(state, commands, output).await || state.abort || state.shutdown || state.generation != generation {
            return Err("human input cancelled or transport closed".into());
        }
        if let Some(response) = state.pending_user_input.as_mut().and_then(|pending| pending.response.take()) {
            return serde_json::to_value(response.decision).map_err(|error| error.to_string());
        }
        if let Some(reason) = state.pending_user_input.as_mut().and_then(|pending| pending.unrouted.take()) {
            return Err(format!("{UNROUTED}: {reason}"));
        }
        let drain_deadline = super::drain::deadline(state);
        tokio::select! {
            _ = super::drain::wait_deadline(drain_deadline) => super::drain::poll(state),
            command = commands.recv() => super::r#loop::control(state, command),
            update = state.subagents.updates.recv() => if let Some(update) = update { state.subagents.apply(&mut state.session, update)?; },
            _ = tokio::time::sleep_until(deadline) => return Err("human input request expired".into()),
        }
    }
}

