use super::{state::AgentState, subagents::Manager};
use crate::session::tree::Session;
use ox_protocol::{canonical::agents::Status, management::{self as m, Response, ResponseForm}};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;

pub const SCHEMA: &str = "ox.child-human-input.v1";
pub const REQUEST: &str = "child_human_input_requested";
pub const FINISH: &str = "child_human_input_finished";
const MAX_REASON: usize = 512;
const REPORTED: [&str; 7] = ["consumed", "refused", "expired", "cancelled", "unrouted", "rejected", "uncertain"];

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Envelope {
    pub session: String,
    pub attempt: String,
    pub form: ResponseForm,
    pub depth: u32,
    pub reply: Value,
}

pub struct Route { pub child: String, pub attempt: String, pub origin: Envelope, pub exposed: Envelope, pub sent: bool, pub acknowledged: bool }

#[derive(Default)]
pub struct Routes { pub pending: BTreeMap<String, Route>, owner: Option<String> }

pub fn now() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_millis().min(u64::MAX as u128) as u64) }
fn bounded(text: &str) -> String { text.chars().filter(|c| !c.is_control()).take(MAX_REASON).collect() }

fn close(session: &mut Session, id: &str, state: &str, reason: &str) -> Result<(), String> {
    session.append("human_route_finished", json!({"schema":SCHEMA,"route_id":id,"state":state,"reason":reason})).map_err(|e| e.to_string())?;
    session.record_execution(FINISH, json!({"schema":SCHEMA,"request_id":id,"state":state,"reason":reason})).map_err(|e| e.to_string())
}

impl Routes {
    pub fn recover(&mut self, session: &mut Session) -> Result<(), String> {
        let owner = session.header["id"].as_str().ok_or("missing session identity")?.to_owned();
        if self.owner.as_deref() == Some(owner.as_str()) { return Ok(()); }
        self.pending.clear();
        let mut open = BTreeMap::new();
        for row in session.entries().iter().filter(|row| row["schema"] == SCHEMA) {
            let Some(id) = row["route_id"].as_str() else { continue };
            match row["type"].as_str() {
                Some("human_route_recorded") => { open.insert(id.to_owned(), false); }
                Some("human_route_forwarded") => { if let Some(sent) = open.get_mut(id) { *sent = true; } }
                Some("human_route_finished") => { open.remove(id); }
                _ => {}
            }
        }
        for (id, sent) in open {
            close(session, &id, if sent { "uncertain" } else { "cancelled" }, "parent owner restarted; the request is not recreated or replayed")?;
        }
        self.owner = Some(owner);
        Ok(())
    }

    pub fn attention(&self, target: &m::Target, child: Option<(&str, &str)>) -> Vec<m::Attention> {
        let now = now();
        self.pending.values().filter(|r| !r.sent && r.exposed.form.expires_at_ms > now
            && child.is_none_or(|(id, attempt)| r.child == id && r.attempt == attempt)).map(|r| m::Attention {
            target: target.clone(), request_id: r.exposed.form.request_id.clone(),
            connection_id: r.exposed.reply["token"].as_str().unwrap_or_default().into(), turn_id: Some(r.attempt.clone()),
            kind: "child_human_input".into(), preview: m::preview(&format!("Child {} attempt {} requires human answers", r.child, r.attempt)),
            response_form: Some(r.exposed.form.clone()),
        }).collect()
    }

    pub fn visible(&self) -> Value {
        json!(self.pending.iter().map(|(id, r)| json!({"id":id,"child_id":r.child,"attempt_id":r.attempt,
            "child_request_id":r.origin.form.request_id,"expires_at_ms":r.exposed.form.expires_at_ms,
            "forwarded":r.sent,"acknowledged":r.acknowledged})).collect::<Vec<_>>())
    }

    fn find(&self, child: &str, attempt: &str, inner: &str) -> Option<&str> {
        self.pending.iter().find(|(_, r)| r.child == child && r.attempt == attempt && r.origin.form.request_id == inner).map(|(id, _)| id.as_str())
    }

    fn finish(&mut self, session: &mut Session, id: &str, state: &str, reason: &str) -> Result<(), String> {
        if self.pending.remove(id).is_some() { close(session, id, state, reason)?; }
        Ok(())
    }
}

impl Manager {
    fn parent_input_envelope(&self, child: &str, attempt: &str, value: &Value) -> Result<Envelope, String> {
        let origin: Envelope = serde_json::from_value(value.clone()).map_err(|_| "invalid child input envelope")?;
        origin.form.validate()?;
        if origin.session != child || origin.attempt != attempt { return Err("child input identity is not the reporting child attempt".into()); }
        if origin.form.expires_at_ms <= now() { return Err("child input request already expired".into()); }
        Ok(origin)
    }

    pub(super) fn child_input(&mut self, session: &mut Session, child: &str, attempt: &str, payload: &Value, finished: bool) -> Result<(), String> {
        self.human_inputs.recover(session)?;
        if finished {
            let inner = payload["request_id"].as_str().unwrap_or_default();
            let Some(id) = self.human_inputs.find(child, attempt, inner).map(str::to_owned) else { return Ok(()); };
            let state = payload["state"].as_str().filter(|state| REPORTED.contains(state)).unwrap_or("uncertain");
            return self.human_inputs.finish(session, &id, state, "child owner reported the request outcome");
        }
        let inner = payload["envelope"]["form"]["requestId"].as_str().unwrap_or_default().to_owned();
        if let Some(id) = self.human_inputs.find(child, attempt, &inner) {
            if serde_json::from_value::<Envelope>(payload["envelope"].clone()).is_ok_and(|origin| origin == self.human_inputs.pending[id].origin) { return Ok(()); }
            return session.record_execution("child_human_input_refused", json!({"schema":SCHEMA,"child_id":child,"attempt_id":attempt,
                "request_id":inner,"reason":"conflicting child input identity","child_notified":false})).map_err(|e| e.to_string());
        }
        let origin = match self.parent_input_envelope(child, attempt, &payload["envelope"]) {
            Ok(origin) => origin,
            Err(reason) => {
                let handle = self.children.get(child).filter(|h| !inner.is_empty() && h.attempt == attempt && !h.commands.is_closed());
                session.record_execution("child_human_input_refused", json!({"schema":SCHEMA,"child_id":child,"attempt_id":attempt,
                    "request_id":inner,"reason":reason,"child_notified":handle.is_some()})).map_err(|e| e.to_string())?;
                if let Some(handle) = handle {
                    let _ = handle.commands.send(json!({"type":"human_input_reply","id":format!("human-unrouted:{inner}"),"request":{"unrouted":inner,"reason":reason}}));
                }
                return Ok(());
            }
        };
        let id = uuid::Uuid::new_v4().to_string();
        let mut exposed = origin.clone();
        exposed.session = session.header["id"].as_str().ok_or("parent session identity missing")?.into();
        exposed.attempt = self.scope.attempt.clone();
        exposed.form.request_id = id.clone();
        exposed.depth += 1;
        exposed.reply = json!({"routeId":id,"token":uuid::Uuid::new_v4().to_string()});
        session.append("human_route_recorded", json!({"schema":SCHEMA,"route_id":id,"child":child,"attempt":attempt,"origin":origin,"exposed":exposed}))
            .map_err(|e| e.to_string())?;
        let envelope = json!({"schema":SCHEMA,"envelope":exposed});
        self.human_inputs.pending.insert(id, Route { child: child.into(), attempt: attempt.into(), origin, exposed, sent: false, acknowledged: false });
        session.record_execution(REQUEST, envelope).map_err(|e| e.to_string())
    }

    pub(super) fn child_input_reply(&mut self, session: &mut Session, child: &str, attempt: &str, id: &str, result: &Value) -> Result<(), String> {
        if !self.human_inputs.pending.get(id).is_some_and(|r| r.child == child && r.attempt == attempt && r.sent && !r.acknowledged) { return Ok(()); }
        let accepted = result["success"] == true;
        let receipt = if accepted { bounded(&result["data"].to_string()) } else { bounded(result["error"].as_str().unwrap_or("child owner rejected the response")) };
        session.append("human_route_acknowledged", json!({"schema":SCHEMA,"route_id":id,"child":child,"attempt":attempt,"accepted":accepted,"receipt":receipt}))
            .map_err(|e| e.to_string())?;
        if accepted { self.human_inputs.pending.get_mut(id).ok_or("child route vanished")?.acknowledged = true; Ok(()) }
        else { self.human_inputs.finish(session, id, "rejected", &receipt) }
    }

    pub(super) fn child_input_ended(&mut self, session: &mut Session, child: &str, attempt: &str) -> Result<(), String> {
        let ids: Vec<_> = self.human_inputs.pending.iter().filter(|(_, r)| r.child == child && r.attempt == attempt).map(|(id, r)| (id.clone(), r.sent)).collect();
        for (id, sent) in ids {
            self.human_inputs.finish(session, &id, if sent { "uncertain" } else { "cancelled" }, "child attempt ended before reporting the request outcome")?;
        }
        Ok(())
    }

    pub(super) fn unroute_input(&mut self, session: &mut Session, id: &str, reason: &str) -> Result<Value, String> {
        let route = self.human_inputs.pending.get(id).ok_or("no pending child input route with this ID")?;
        if route.sent { return Ok(json!({"state":"forwarded","request_id":id})); }
        let (child, attempt, inner) = (route.child.clone(), route.attempt.clone(), route.origin.form.request_id.clone());
        self.human_inputs.finish(session, id, "unrouted", reason)?;
        if let Some(handle) = self.children.get(&child).filter(|h| h.attempt == attempt) {
            let _ = handle.commands.send(json!({"type":"human_input_reply","id":format!("human-unrouted:{inner}"),"request":{"unrouted":inner,"reason":reason}}));
        }
        Ok(json!({"state":"unrouted","request_id":id}))
    }

    pub(super) fn forward_input(&mut self, session: &mut Session, request: &Value, outer: Option<(&m::Action, &m::Receipt)>) -> Result<Value, String> {
        self.human_inputs.recover(session)?;
        let id = request["binding"]["routeId"].as_str().ok_or("child route ID missing")?;
        if let Some(record) = session.entries().iter().find(|r| r["schema"] == SCHEMA && r["type"] == "human_route_forwarded" && r["route_id"] == id) {
            return if record["request"] == *request { Ok(record["receipt"].clone()) } else { Err("child route response conflicts with the forwarded answer".into()) };
        }
        let route = self.human_inputs.pending.get(id).ok_or("child input route resolved or parent owner restarted")?;
        if route.sent || request["binding"] != route.exposed.reply { return Err("foreign or duplicate child input route".into()); }
        let mut response = Response::decode(&request["response"].to_string())?;
        route.exposed.form.validate_response(&response, now())?;
        let child = session.agent_state().children.get(&route.child).ok_or("child input owner missing")?;
        if child.attempt_id != route.attempt || child.status != Status::Running { return Err("stale child input attempt".into()); }
        let handle = self.children.get(&route.child).ok_or("child input owner is not active")?;
        if handle.attempt != route.attempt { return Err("child handle attempt changed".into()); }
        if handle.commands.is_closed() { return Err("child command queue closed".into()); }
        response.request_id = route.origin.form.request_id.clone();
        let command = json!({"type":"human_input_reply","id":format!("human:{id}"),"request":{"binding":route.origin.reply,"response":response}});
        let receipt = json!({"state":"forwarded","consumed":false,"route_id":id,"child_id":route.child,"attempt_id":route.attempt,
            "child_request_id":route.origin.form.request_id});
        session.append("human_route_forwarded", json!({"schema":SCHEMA,"route_id":id,"child":route.child,"attempt":route.attempt,
            "request":request,"receipt":receipt,"action":outer.map(|(action, _)| action),"outer_receipt":outer.map(|(_, receipt)| receipt)}))
            .map_err(|e| e.to_string())?;
        self.human_inputs.pending.get_mut(id).ok_or("child route vanished")?.sent = true;
        let _ = handle.commands.send(command);
        Ok(receipt)
    }
}

pub fn management(state: &mut AgentState, action: &m::Action) -> m::Receipt {
    let reject = |message: String| m::Receipt { target: action.target.clone(), action: action.action, outcome: m::Outcome::Rejected, message, owner_receipt: None };
    if let Err(error) = state.subagents.human_inputs.recover(&mut state.session) { return reject(error); }
    let result = (|| -> Result<m::Receipt, String> {
        let row = super::management::detail(state, &action.target)?;
        let captured = action.attention.as_ref().ok_or("original child attention required")?;
        for record in state.session.entries().iter().filter(|r| r["schema"] == SCHEMA && r["type"] == "human_route_forwarded" && r["action"].is_object()) {
            let original: m::Action = serde_json::from_value(record["action"].clone()).map_err(|_| "invalid retained child input action")?;
            if original.request_id == action.request_id || original.attention.as_ref().is_some_and(|a| a.request_id == captured.request_id) {
                if original != *action { return Err("child human input action conflicts with the original".into()); }
                return serde_json::from_value(record["outer_receipt"].clone()).map_err(|_| "invalid retained child input receipt".into());
            }
        }
        if state.shutdown || state.changing { return Err("parent owner is shutting down or changing session".into()); }
        if action.expected_generation != row.generation || action.expected_turn_id != row.turn_id {
            return Err("stale child input target or attempt".into());
        }
        if !row.attention.contains(captured) { return Err("child input attention changed or resolved".into()); }
        let response = Response::decode(action.text.as_deref().ok_or("typed child response required")?)?;
        if response.request_id != captured.request_id { return Err("foreign child input response".into()); }
        let route = state.subagents.human_inputs.pending.get(&captured.request_id).ok_or("child input no longer pending")?;
        let request = json!({"binding":route.exposed.reply,"response":response});
        let receipt = m::Receipt { target: action.target.clone(), action: action.action, outcome: m::Outcome::Accepted,
            message: "Response durably forwarded to the child owner; child acceptance and consumption are separate outcomes".into(),
            owner_receipt: Some(json!({"state":"forwarded","consumed":false,"requestId":captured.request_id,"responseId":response.response_id,
                "childId":route.child,"attemptId":route.attempt}).to_string()) };
        state.subagents.forward_input(&mut state.session, &request, Some((action, &receipt)))?;
        Ok(receipt)
    })();
    result.unwrap_or_else(reject)
}

