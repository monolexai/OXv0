use super::tree::Session;
use crate::agent::types::EngineEvent;
use ox_protocol::canonical::{journal::{Event, ToolStatus}, message::CanonicalMessageBodyV1, types::{Block,Role,Runtime}};
use std::collections::{HashMap, HashSet};
use std::time::Instant;

const OUTPUT_TURN_SCHEMA: &str = "ox.output_turn.v1";

pub(super) struct OutputTurn {
    turn_id: String,
    started_at: String,
    started: Instant,
    had_work: bool,
}

impl Session {
    pub(crate) fn canonical_frontier(&self) -> Option<serde_json::Value> {
        Some(serde_json::json!({"sessionId":self.canonical.session_id.as_ref()?,
            "sequence":self.canonical.sequence,"digest":self.canonical.digest.as_ref()?}))
    }

    pub(crate) fn inflight_messages(&self) -> Vec<serde_json::Value> {
        self.canonical.messages.iter()
            .filter(|message| message.status == ox_protocol::canonical::journal::MessageStatus::Streaming)
            .map(|message| serde_json::json!({"messageId":message.message_id,
                "message":ox_protocol::canonical::legacy_message(&message.message)}))
            .collect()
    }

    pub(crate) fn management_turn_id(&self) -> Option<&str> {
        self.output_turn.as_ref().map(|turn| turn.turn_id.as_str())
    }
    pub fn record_execution(&mut self, name: &str, payload: serde_json::Value) -> crate::Result<()> {
        self.append_canonical(Event::Lifecycle{name:name.into(),payload})
    }
    pub fn agent_state(&self) -> &ox_protocol::canonical::agents::State { &self.canonical.agents }

    pub fn record_agent(&mut self, event: ox_protocol::canonical::agents::Event) -> crate::Result<()> {
        let record = ox_protocol::canonical::agents::Record {
            schema: ox_protocol::canonical::agents::SCHEMA.into(),
            parent_id: self.header["id"].as_str().ok_or("missing parent ID")?.into(),
            sequence: self.canonical.agents.sequence + 1, event,
        };
        self.append_canonical(Event::Agent { record })
    }

    pub fn uncertain_tools(&self) -> bool {
        self.canonical.tools.values().any(|t| matches!(t.status,
            ox_protocol::canonical::journal::ToolStatus::Started | ox_protocol::canonical::journal::ToolStatus::Uncertain))
    }
    pub fn uncertain_tool_ids(&self) -> std::collections::BTreeSet<String> {
        self.canonical.tools.iter().filter(|(_, t)| matches!(t.status,
            ox_protocol::canonical::journal::ToolStatus::Started | ox_protocol::canonical::journal::ToolStatus::Uncertain))
            .map(|(id, _)| id.clone()).collect()
    }
    pub fn mark_tool_uncertain(&mut self,id:&str)->crate::Result<()> {
        if self.canonical.tools.get(id).is_some_and(|tool|tool.status==ox_protocol::canonical::journal::ToolStatus::Started) {
            self.append_canonical(Event::ToolUncertain{invocation_id:id.into(),reason:"native worker acknowledgement lost; reconcile before retry".into()})?;
        }
        Ok(())
    }
    pub(super) fn recover_tools(&mut self, streamed: &HashSet<String>)->crate::Result<()> {
        let mut unmatched: Vec<(String, String, String, Option<ToolStatus>)> = Vec::new();
        let messages: HashMap<_, _> = self.canonical.messages.iter()
            .map(|message| (message.message_id.as_str(), message)).collect();
        let ancestry = self.active_entries();
        let mut call_owners = HashMap::new();
        let mut recorded_pairs = HashSet::new();
        for entry in &ancestry {
            if entry["message"]["role"] == "toolResult" {
                if let Some(id) = entry["message"]["toolCallId"].as_str() {
                    if let Some(owner) = call_owners.get(id) { recorded_pairs.insert((*owner, id)); }
                }
            } else if let Some(message) = entry["id"].as_str().and_then(|id| messages.get(id)) {
                if message.message.role != Role::Assistant { continue; }
                for block in &message.message.content {
                    if let Block::ToolUse { native_id, .. } = block {
                        call_owners.insert(native_id.as_str(), message.message_id.as_str());
                    }
                }
            }
        }
        let active = super::context::select_entries(ancestry, &[]);
        for (entry, replacement) in super::context::editable_entries(&active) {
            if entry["message"]["role"] == "toolResult" {
                if let Some(id) = entry["message"]["toolCallId"].as_str() {
                    unmatched.retain(|(_, call_id, _, _)| call_id != id);
                }
                continue;
            }
            if replacement.is_some() { continue; }
            let Some(message) = entry["id"].as_str().and_then(|id| messages.get(id)) else { continue; };
            if message.message.role != Role::Assistant { continue; }
            for block in &message.message.content {
                let Block::ToolUse { native_id, native: Some(native), .. } = block else { continue; };
                if native.provider != Runtime::Ox { continue; }
                if recorded_pairs.contains(&(message.message_id.as_str(), native_id.as_str())) { continue; }
                let status = self.canonical.tools.get(native_id)
                    .filter(|tool| tool.message_id == message.message_id).map(|tool| tool.status);
                if !streamed.contains(&message.message_id) && status.is_none() { continue; }
                if status == Some(ToolStatus::Completed) { continue; }
                if unmatched.iter().any(|(_, id, _, _)| id == native_id) {
                    return Err("ambiguous unmatched native tool ID during recovery".into());
                }
                unmatched.push((message.message_id.clone(), native_id.clone(), native.name.clone(), status));
            }
        }
        let children: Vec<_> = self.canonical.agents.children.iter()
            .filter(|(_, child)| child.status == ox_protocol::canonical::agents::Status::Running)
            .map(|(id, child)| (id.clone(), child.attempt_id.clone())).collect();
        for (child_id, attempt_id) in children {
            self.record_agent(ox_protocol::canonical::agents::Event::Interrupted {
                child_id, attempt_id, reason: "parent restarted; no child execution was replayed".into(),
            })?;
        }
        let pending:Vec<_>=self.canonical.tools.iter().filter(|(_,tool)|tool.status==ToolStatus::Started)
            .map(|(id,tool)|(id.clone(),tool.message_id.clone())).collect();
        for (id, message_id) in pending {
            let known=self.entries().iter().rev().find(|entry|
                entry["message"]["role"]=="toolResult" && entry["message"]["toolCallId"]==id
                && self.entries_to(entry["id"].as_str()).is_ok_and(|path|
                    path.iter().rev().find(|ancestor|
                        ancestor["message"]["role"]=="assistant"
                        && ancestor["message"]["content"].as_array().is_some_and(|blocks|
                            blocks.iter().any(|block| block["type"]=="toolCall" && block["id"]==id)))
                        .is_some_and(|ancestor| ancestor["id"]==message_id)))
                .and_then(|entry|ox_protocol::canonical::tool_result(&entry["message"]).ok());
            if let Some(result)=known {
                self.append_canonical(Event::ToolCompleted{invocation_id:id,result})?;
            }else{
                self.append_canonical(Event::ToolUncertain{invocation_id:id.clone(),reason:"runtime restarted before durable tool completion".into()})?;
            }
        }
        for (message_id, id, name, status) in unmatched {
            if self.canonical.tools.get(&id).is_some_and(|tool|
                tool.message_id==message_id && tool.status==ToolStatus::Completed) { continue; }
            let uncertain = matches!(status, Some(ToolStatus::Started | ToolStatus::Uncertain));
            let text = if uncertain {
                "The tool outcome is unknown after runtime interruption. Its external effects may already have occurred. Do not repeat the action without reconciliation."
            } else {
                "The tool was not executed: the runtime stopped before durable tool start. This recovery result does not grant approval or retry the action."
            };
            self.append_message(serde_json::json!({"role":"toolResult","toolCallId":id,"toolName":name,"isError":true,
                "content":[{"type":"text","text":text}],
                "durationMs":null,
                "details":{"outcome":if uncertain {"uncertain"} else {"not_executed"},"recoveryObservation":true,
                    "durationMs":null,"durationBasis":"unavailable_after_recovery",
                    "executionStarted":if uncertain {serde_json::Value::Null} else {serde_json::json!(false)}},
                "timestamp":chrono::Utc::now().timestamp_millis()}))?;
        }
        Ok(())
    }

    pub fn take_canonical_output(&mut self)->Option<Vec<u8>> {self.pending_records.pop_front()}

    pub fn capture_event(&mut self,event:&EngineEvent)->crate::Result<()> {
        let group = match event {
            EngineEvent::Start => self.output_turn.is_none(),
            EngineEvent::MessageStart => self.streaming_message.is_none(),
            EngineEvent::End {error: None, ..} => self.streaming_message.is_none() && self.output_turn.is_some(),
            _ => false,
        };
        if group {
            self.group_records(|session| session.record_event(event))
        } else {
            self.record_event(event)
        }
    }

    fn record_event(&mut self,event:&EngineEvent)->crate::Result<()> {
        match event {
            EngineEvent::Canonical(_) | EngineEvent::CanonicalReplayEnd | EngineEvent::Barrier(_)
                | EngineEvent::ToolArgumentPreview{..} | EngineEvent::Prediction(_) | EngineEvent::LoopState(_) => return Ok(()),
            EngineEvent::MessageStart => {
                self.interrupt_stream("response replaced")?;
                self.append("turn_failure",serde_json::json!({"facts":null}))?;
                let id=uuid::Uuid::new_v4().to_string();
                self.append_canonical(Event::MessageStarted{message_id:id.clone(),message:CanonicalMessageBodyV1{
                    role:Role::Assistant,content:vec![Block::Thinking{value:String::new(),signature:None},Block::Text{value:String::new()}],
                    phase:None,attribution:None,model:None,usage:None,authorship:None,facts:None}})?;
                self.streaming_message=Some(id);
            }
            EngineEvent::Token(text) | EngineEvent::Thinking(text) => {
                let Some(id)=self.streaming_message.clone() else { return Ok(()); };
                let index=if matches!(event,EngineEvent::Token(_)){1}else{0};
                let Some(message)=self.canonical.messages.iter().find(|m|m.message_id==id) else { return Ok(()); };
                let offset=match &message.message.content[index]{Block::Text{value}|Block::Thinking{value,..}=>value.len(),_=>return Ok(())};
                self.append_canonical(Event::BlockDelta{message_id:id,block_index:index,offset,text:text.clone()})?;
            }
            EngineEvent::MessageEnd(_) => {},
            EngineEvent::FailureFacts(value) => {
                self.append("turn_failure",serde_json::json!({"facts":value}))?;
            }
            EngineEvent::End {error,..} => {
                if let Some(reason) = error.as_deref().filter(|reason| !ox_wire::aborted::is_abort(reason)) {
                    self.fail_stream(reason)?;
                }
                self.interrupt_stream(error.as_deref().unwrap_or("response ended without a complete message"))?;
                self.complete_output_turn(error.is_none())?;
                self.append_canonical(Event::Lifecycle{name:"agent_settled".into(),payload:serde_json::json!({"error":error})})?;
            }
            EngineEvent::ToolStart(call) => {
                let id=call["id"].as_str().ok_or("missing tool ID")?.to_owned();
                if let Some(turn) = self.output_turn.as_mut() { turn.had_work = true; }
                let message=self.canonical.messages.iter().rev().find_map(|m|m.message.content.iter().enumerate().find(|(_,b)|matches!(b,Block::ToolUse{native_id,..} if native_id==&id)).map(|(i,_)|(m.message_id.clone(),i)));
                if let Some((message_id,block_index))=message {
                    self.append_canonical(Event::ToolAdmitted{invocation_id:id.clone(),message_id,block_index})?;
                    self.append_canonical(Event::ToolStarted{invocation_id:id})?;
                }
                self.append_canonical(Event::Lifecycle{name:"tool_started".into(),payload:call.clone()})?;
            }
            EngineEvent::ToolEnd(result) => {
                let id=result["toolCallId"].as_str().unwrap_or("").to_owned();
                if self.canonical.tools.get(&id).is_some_and(|tool|tool.status==ox_protocol::canonical::journal::ToolStatus::Started) {
                    if let Ok(completed)=ox_protocol::canonical::tool_result(result) {
                        self.append_canonical(Event::ToolCompleted{invocation_id:id,result:completed})?;
                    }
                }
                self.append_canonical(Event::Lifecycle{name:"tool_completed".into(),payload:result.clone()})?;
            }
            EngineEvent::ToolDelta{id,delta} => self.append_canonical(Event::Lifecycle{name:"tool_output".into(),payload:serde_json::json!({"invocation_id":id,"text":delta})})?,
            EngineEvent::Start => {
                self.start_output_turn()?;
                for value in crate::tui_bridge::delta::observation_packets(event) {
                    self.append_canonical(Event::Lifecycle{name:value["type"].as_str().unwrap_or("runtime").into(),payload:value.clone()})?;
                }
            }
            other => {
                for value in crate::tui_bridge::delta::observation_packets(other) {
                    self.append_canonical(Event::Lifecycle{name:value["type"].as_str().unwrap_or("runtime").into(),payload:value.clone()})?;
                }
            }
        }
        Ok(())
    }

    fn start_output_turn(&mut self)->crate::Result<()> {
        if self.output_turn.is_some() { return Ok(()); }
        let turn_id=uuid::Uuid::new_v4().to_string();
        let started=Instant::now();
        let started_at=chrono::Utc::now().to_rfc3339();
        self.append_canonical(Event::Lifecycle{name:"output_turn_started".into(),payload:serde_json::json!({
            "schema":OUTPUT_TURN_SCHEMA,
            "turn_id":turn_id.clone(),
            "started_at":started_at.clone(),
            "source":"live"
        })})?;
        self.output_turn=Some(OutputTurn{turn_id,started_at,started,had_work:false});
        Ok(())
    }

    fn complete_output_turn(&mut self,completed:bool)->crate::Result<()> {
        let Some(turn)=self.output_turn.take() else { return Ok(()); };
        let duration_ms=u64::try_from(turn.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.append_canonical(Event::Lifecycle{name:"output_turn_completed".into(),payload:serde_json::json!({
            "schema":OUTPUT_TURN_SCHEMA,
            "turn_id":turn.turn_id,
            "started_at":turn.started_at,
            "completed_at":chrono::Utc::now().to_rfc3339(),
            "duration_ms":duration_ms,
            "had_work":turn.had_work,
            "status":if completed{"completed"}else{"failed"},
            "source":"live"
        })})?;
        Ok(())
    }

    fn fail_stream(&mut self, reason: &str) -> crate::Result<()> {
        let Some(id) = self.streaming_message.as_ref() else { return Ok(()); };
        let Some(stream) = self.canonical.messages.iter().find(|message| &message.message_id == id) else {
            return Ok(());
        };
        let mut message = ox_protocol::canonical::legacy_message(&stream.message);
        message["stopReason"] = serde_json::json!("error");
        message["endKind"] = serde_json::json!("failed");
        message["errorMessage"] = serde_json::json!(reason.chars().take(4096).collect::<String>());
        if let Some(facts)=self.canonical.state.get("turn_failure").and_then(|value|value.get("facts")).filter(|value|value.is_object()) {
            if let Some(status)=facts["httpStatus"].as_u64().filter(|status|(100..=599).contains(status)) {
                message["httpStatus"]=serde_json::json!(status);
            }
            if let Some(kind)=facts["kind"].as_str() {message["errorKind"]=serde_json::json!(kind);}
            if let Some(retryable)=facts["retryable"].as_bool() {message["retryable"]=serde_json::json!(retryable);}
            if let Some(provider_error) = facts.get("providerError") {
                message["providerError"] = provider_error.clone();
            }
        }
        message["timestamp"] = serde_json::json!(chrono::Utc::now().timestamp_millis());
        self.append_message(message)?;
        Ok(())
    }

    fn interrupt_stream(&mut self,reason:&str)->crate::Result<()> {
        if let Some(id)=self.streaming_message.take(){
            self.append_canonical(Event::MessageInterrupted{message_id:id,reason:reason.chars().take(128).collect()})?;
        }
        Ok(())
    }
}
