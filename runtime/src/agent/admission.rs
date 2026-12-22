use super::{queue::Queue, state::AgentState, types::StreamingBehavior};
use crate::session::tree::Session;
use ox_protocol::prompt::{PromptMode, PromptOrigin, PromptSubmission};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const SCHEMA: &str = "ox.admission.v1";
const MAX_ID: usize = 256;
const MAX_HISTORY: usize = 4096;
const MAX_PAGE: usize = 128;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "source", rename_all = "snake_case")]
pub enum Input {
    Rpc { text: String, images: Vec<Value>, streaming_behavior: Option<StreamingBehavior> },
    External { prompt: PromptSubmission, mode: PromptMode },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action { Read, Resume, Cancel }

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Prepared {
    pub(super) text: String,
    pub(super) images: Vec<Value>,
    pub(super) follow_up: bool,
    pub(super) origin: Option<PromptOrigin>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) resources: Option<super::resources::Accepted>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase { Queued, Paused, Running, Completed, Cancelled, Uncertain }

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Cursor { session_id: String, sequence: u64 }

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Receipt {
    admission_id: String,
    session_id: String,
    state: Phase,
    cursor: Cursor,
    operation_id: Option<String>,
    outcome: Option<Value>,
    effect_uncertain: bool,
}

impl Receipt {
    fn value(&self) -> Value {
        let mut value = serde_json::to_value(self).expect("bounded admission receipt");
        value["durability"] = json!(if matches!(self.state, Phase::Completed | Phase::Cancelled)
            && !self.effect_uncertain { "durable_completion" } else { "recoverable_intent" });
        value["disposition"] = json!(match self.state {
            Phase::Queued => "queued", Phase::Paused => "paused", Phase::Running => "started",
            Phase::Completed => "completed", Phase::Cancelled => "cancelled", Phase::Uncertain => "uncertain",
        });
        value["retryAdvice"] = json!(match self.state {
            Phase::Paused => "explicit_resume_or_cancel",
            Phase::Uncertain => "reconcile_before_new_admission",
            Phase::Completed | Phase::Cancelled => "no_retry_needed",
            _ => "query_same_admission",
        });
        value
    }
}

#[derive(Clone)]
struct Entry { digest: String, prepared: Option<Prepared>, receipt: Receipt, baseline: Option<Baseline>, carried: bool }

#[derive(Clone, Default)]
struct Baseline {
    custody: std::collections::BTreeSet<(String, String)>,
    tools: std::collections::BTreeSet<String>,
    children: BTreeMap<String, (String, usize, usize, Option<String>)>,
}

impl Baseline {
    fn capture(session: &Session) -> Self {
        let children = session.agent_state().children.iter()
            .filter(|(_, child)| child.status == ox_protocol::canonical::agents::Status::Running)
            .map(|(id, child)| (id.clone(), (child.attempt_id.clone(), child.messages.len(), child.resumes.len(), child.cancellation.clone())))
            .collect();
        Self { custody: session.unresolved_custody().clone(), tools: session.uncertain_tool_ids(), children }
    }

    fn settle(&self, session: &Session) -> (bool, usize, usize, bool) {
        let agents = session.agent_state();
        let touched = |child: &str| self.children.get(child).is_some_and(|(attempt, messages, resumes, cancellation)|
            agents.children.get(child).is_none_or(|now| now.attempt_id != *attempt || now.messages.len() != *messages
                || now.resumes.len() != *resumes || now.cancellation != *cancellation));
        let inherited = |pair: &(String, String)| self.custody.contains(pair)
            || self.children.get(&pair.0).is_some_and(|(attempt, ..)| *attempt == pair.1);
        let (mut uncertain, mut known, mut inherited_custody) = (false, true, 0);
        for pair in session.unresolved_custody() {
            if touched(&pair.0) { uncertain = true; known = false; }
            else if inherited(pair) { inherited_custody += 1; }
            else { uncertain = true; }
        }
        let tools = session.uncertain_tool_ids();
        let inherited_tools = tools.iter().filter(|id| self.tools.contains(*id)).count();
        if tools.len() > inherited_tools { uncertain = true; }
        (uncertain, inherited_custody, inherited_tools, known)
    }
}

#[derive(Default)]
pub(crate) struct Ledger {
    entries: BTreeMap<String, Entry>,
    compacted: usize,
}

impl Ledger {
    pub(crate) fn recover(session: &Session) -> Self {
        let session_id = session.header["id"].as_str().unwrap_or_default();
        let mut ledger = Self::default();
        for record in session.entries().iter().filter(|entry| entry["schema"] == SCHEMA
            && entry["sessionId"] == session_id) {
            match record["type"].as_str() {
                Some("admission_recorded") => {
                    let Some(id) = record["admissionId"].as_str() else { continue };
                    if ledger.entries.contains_key(id) {
                        continue;
                    }
                    let digest = match serde_json::from_value::<Input>(record["input"].clone()) {
                        Ok(input) => match digest(&input) { Ok(digest) => digest, Err(_) => continue },
                        Err(_) => record["payloadDigest"].as_str().unwrap_or_default().to_owned(),
                    };
                    let Ok(prepared) = serde_json::from_value::<Prepared>(record["prepared"].clone()) else { continue };
                    let Ok(receipt) = serde_json::from_value::<Receipt>(record["receipt"].clone()) else { continue };
                    ledger.entries.insert(id.into(), Entry { digest, prepared: Some(prepared), receipt, baseline: None,
                        carried: record["carried"] == true });
                }
                Some("admission_state") => {
                    let Ok(receipts) = serde_json::from_value::<Vec<Receipt>>(record["receipts"].clone()) else { continue };
                    for receipt in receipts {
                        let Some(entry) = ledger.entries.get_mut(&receipt.admission_id) else { continue };
                        if !matches!(receipt.state, Phase::Queued | Phase::Paused | Phase::Running) { entry.prepared = None; }
                        entry.receipt = receipt;
                    }
                }
                _ => continue,
            }
        }
        for entry in ledger.entries.values_mut() {
            match entry.receipt.state {
                Phase::Queued if entry.carried => {}
                Phase::Queued => entry.receipt.state = Phase::Paused,
                Phase::Running => {
                    entry.prepared = None;
                    entry.receipt.state = Phase::Uncertain;
                    entry.receipt.effect_uncertain = true;
                    entry.receipt.outcome = Some(json!({"reason":"runtime_restarted_after_running_fence"}));
                }
                _ => {}
            }
        }
        ledger.compact();
        ledger
    }

    fn compact(&mut self) {
        while self.entries.len() > MAX_HISTORY {
            let Some(oldest) = self.entries.iter()
                .filter(|(_, entry)| matches!(entry.receipt.state, Phase::Completed | Phase::Cancelled))
                .min_by_key(|(_, entry)| entry.receipt.cursor.sequence).map(|(id, _)| id.clone()) else { break };
            self.entries.remove(&oldest);
            self.compacted += 1;
        }
    }

    pub(crate) fn summary(&self) -> Value {
        json!({"count":self.entries.len(),
            "paused":self.entries.values().filter(|entry| entry.receipt.state == Phase::Paused).count(),
            "uncertain":self.entries.values().filter(|entry| entry.receipt.state == Phase::Uncertain
                || entry.receipt.effect_uncertain).count(),"recoveryError":null})
    }

    pub(crate) fn active_links(&self) -> Value {
        json!(self.entries.values().filter(|entry| entry.receipt.state == Phase::Running)
            .map(|entry| json!({"admissionId":entry.receipt.admission_id,
                "operationId":entry.receipt.operation_id})).collect::<Vec<_>>())
    }
}

pub fn validate_id(id: &str) -> Result<(), String> {
    if id.is_empty() || id.len() > MAX_ID {
        return Err("admissionId must be 1..256 bytes".into());
    }
    Ok(())
}

pub(crate) fn validate_target(state: &AgentState, session_id: &str) -> Result<(), String> {
    if session_id.is_empty() || session_id.len() > MAX_ID {
        return Err("sessionId must be bounded nonempty text".into());
    }
    if state.session.header["id"] != session_id {
        return Err("AdmissionSessionMismatch: request targets a different session".into());
    }
    Ok(())
}

fn digest(input: &Input) -> Result<String, String> {
    struct Hashing { hasher: Sha256 }
    impl std::io::Write for Hashing {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.hasher.update(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
    }
    let mut digest = Hashing { hasher: Sha256::new() };
    serde_json::to_writer(&mut digest, input).map_err(|e| e.to_string())?;
    Ok(format!("{:x}", digest.hasher.finalize()))
}

fn validate_prepared(prepared: &Prepared) -> Result<(), String> {
    crate::ai::image::validate_prompt(&prepared.text, &prepared.images)
}

fn next_cursor(session: &Session) -> Result<Cursor, String> {
    let frontier = session.canonical_frontier().ok_or("canonical admission frontier unavailable")?;
    let sequence = frontier["sequence"].as_u64().ok_or("invalid canonical sequence")?
        .checked_add(1).ok_or("canonical sequence exhausted")?;
    Ok(Cursor { session_id: session.header["id"].as_str().ok_or("session identity unavailable")?.into(), sequence })
}

fn queue_prepared(queue: &mut Queue, id: &str, prepared: &Prepared) -> Result<(), String> {
    queue.push_admission(id.into(), prepared.text.clone(), prepared.images.clone(), prepared.follow_up, prepared.origin.clone())?;
    Ok(())
}

pub(super) fn prior_receipt(state: &AgentState, id: &str, input: &Input) -> Result<Option<Value>, String> {
    validate_id(id)?;
    let digest = digest(input)?;
    if let Some(previous) = state.admissions.entries.get(id) {
        return if previous.digest == digest { Ok(Some(previous.receipt.value())) }
            else { Err("AdmissionConflict: admissionId already belongs to a different payload".into()) };
    }
    if state.admissions.compacted > 0 {
        if let Some((original, receipt)) = journal_receipt(&state.session, id) {
            return if original == digest { Ok(Some(receipt)) }
                else { Err("AdmissionConflict: admissionId already belongs to a different payload".into()) };
        }
    }
    Ok(None)
}

fn journal_receipt(session: &Session, id: &str) -> Option<(String, Value)> {
    let session_id = session.header["id"].as_str().unwrap_or_default();
    let mut found: Option<(String, Value)> = None;
    for record in session.entries().iter().filter(|entry| entry["schema"] == SCHEMA && entry["sessionId"] == session_id) {
        match record["type"].as_str() {
            Some("admission_recorded") if record["admissionId"] == id => {
                found = record["payloadDigest"].as_str().map(|digest| (digest.to_owned(), record["receipt"].clone()));
            }
            Some("admission_state") => if let Some(found) = found.as_mut() {
                if let Some(receipt) = record["receipts"].as_array()
                    .and_then(|receipts| receipts.iter().find(|receipt| receipt["admissionId"] == id)) {
                    found.1 = receipt.clone();
                }
            },
            _ => {}
        }
    }
    let (digest, receipt) = found?;
    let receipt: Receipt = serde_json::from_value(receipt).ok()?;
    Some((digest, receipt.value()))
}

pub(super) fn prepare_input(state: &AgentState, input: &Input) -> Result<Prepared, String> {
    let prepared = match input {
        Input::Rpc { text, images, streaming_behavior } => {
            let expanded = state.resources.as_ref().map(|config|
                crate::resources::admission::expand_with_skill_paths(text, &state.cwd, config, &state.template_paths, &state.skill_paths))
                .transpose()?.unwrap_or_else(|| text.clone());
            crate::ai::image::validate_prompt(&expanded, images)?;
            Prepared { text: expanded, images: images.clone(), resources: Some(super::resources::capture(state)?),
                follow_up: !matches!(streaming_behavior, Some(StreamingBehavior::Steer)), origin: None }
        }
        Input::External { prompt, mode } => {
            prompt.validate(state.session.header["id"].as_str().unwrap_or_default()).map_err(|e| format!("invalid prompt: {e:?}"))?;
            let steer = *mode == PromptMode::Steer && state.running && !state.direct_bash && !state.compacting && !state.abort;
            Prepared { text: prompt.text.clone(), images: vec![], resources: Some(super::resources::capture(state)?), follow_up: !steer, origin: Some(prompt.origin.clone()) }
        }
    };
    Ok(prepared)
}

pub(super) fn commit_prepared(state: &mut AgentState, id: String, input: Input, prepared: Prepared) -> Result<Value, String> {
    commit_prepared_with_plan(state, id, input, prepared, None)
}

pub(super) fn admit_plan_review(state: &mut AgentState, text: String, document_id: &str, approve: bool) -> Result<Value, String> {
    crate::ai::image::validate_prompt(&text, &[])?;
    let prepared = Prepared { text: text.clone(), images: vec![], follow_up: true,
        origin: None, resources: Some(super::resources::capture(state)?) };
    let input = Input::Rpc { text, images: vec![], streaming_behavior: None };
    commit_prepared_with_plan(state, uuid::Uuid::new_v4().to_string(), input, prepared,
        Some(json!({"documentId": document_id, "action": if approve { "approve" } else { "refine" }})))
}

pub(super) fn admit_loop(state:&mut AgentState,id:String,text:String,origin:PromptOrigin,resources:super::resources::Accepted)->Result<Value,String> {
    let prompt=PromptSubmission{origin:origin.clone(),text:text.clone()};
    prompt.validate(state.session.header["id"].as_str().unwrap_or("")).map_err(|error|format!("invalid loop continuation: {error:?}"))?;
    let input=Input::External{prompt,mode:PromptMode::Prompt};
    let prepared=Prepared{text,images:vec![],follow_up:true,origin:Some(origin),resources:Some(resources)};
    commit_prepared(state,id,input,prepared)
}

fn commit_prepared_with_plan(state: &mut AgentState, id: String, input: Input, prepared: Prepared, plan_review: Option<Value>) -> Result<Value, String> {
    if let Some(receipt) = prior_receipt(state, &id, &input)? { return Ok(receipt); }
    let carried = state.shutdown || state.drain.is_some()
        || (matches!(&input, Input::Rpc { .. }) && state.running && state.abort);
    let digest = digest(&input)?;
    validate_prepared(&prepared)?;
    let mut queue = state.queue.clone();
    if !carried { queue_prepared(&mut queue, &id, &prepared)?; }
    let cursor = next_cursor(&state.session)?;
    let receipt = Receipt { admission_id: id.clone(), session_id: cursor.session_id.clone(), state: Phase::Queued,
        cursor, operation_id: None, outcome: None, effect_uncertain: false };
    let candidate = Entry { digest: digest.clone(), prepared: Some(prepared.clone()), receipt: receipt.clone(), baseline: None, carried };
    let mut record = json!({"schema":SCHEMA,"sessionId":receipt.session_id,
        "admissionId":id,"payloadDigest":digest,"input":input,"prepared":prepared,"receipt":receipt});
    if carried { record["carried"] = json!(true); }
    if let Some(review) = plan_review { record["planReview"] = review; }
    state.session.append("admission_recorded", record)
        .map_err(|error| {
            if matches!(error.to_string().as_str(), "session record too large" | "canonical journal record too large") {
                "admission original and prepared images exceed the 8 MiB journal record limit; use smaller images".into()
            } else { error.to_string() }
        })?;
    state.admissions.entries.insert(id, candidate);
    state.admissions.compact();
    state.queue = queue;
    let kind = if prepared.follow_up { ox_queue::Kind::FollowUp } else { ox_queue::Kind::Steering };
    if !carried && ox_queue::starts_operation_when_idle(kind) {
        state.resume_queued = true;
    }
    let mut value = receipt.value();
    if carried { value["carried"] = json!(true); }
    Ok(value)
}

pub(crate) fn queue_carried(state: &mut AgentState) -> Result<(), String> {
    if state.drain.is_some() || state.shutdown || (state.running && state.abort) { return Ok(()); }
    let carried: Vec<(String, Prepared)> = state.admissions.entries.iter_mut()
        .filter(|(_, entry)| entry.carried && entry.receipt.state == Phase::Queued)
        .filter_map(|(id, entry)| { entry.carried = false; entry.prepared.clone().map(|prepared| (id.clone(), prepared)) })
        .collect();
    for (id, prepared) in &carried { queue_prepared(&mut state.queue, id, prepared)?; }
    if !carried.is_empty() { state.resume_queued = true; }
    Ok(())
}

pub(crate) fn admit(state: &mut AgentState, id: String, input: Input) -> Result<Value, String> {
    if let Some(receipt) = prior_receipt(state, &id, &input)? { return Ok(receipt); }
    let prepared = prepare_input(state, &input)?;
    if !prepared.images.is_empty() { return Err("image admission requires asynchronous preparation".into()); }
    commit_prepared(state, id, input, prepared)
}

pub(super) fn start_immediate(state: &mut AgentState, text: String, images: Vec<Value>,
    origin: Option<PromptOrigin>) -> Result<Value, String> {
    let id = uuid::Uuid::new_v4().to_string();
    let input = Input::Rpc { text:text.clone(), images:images.clone(), streaming_behavior:None };
    let prepared = Prepared { text:text.clone(), images:images.clone(), follow_up:true,
        origin:origin.clone(), resources:Some(super::resources::capture(state)?) };
    let queue = state.queue.clone(); let resume = state.resume_queued;
    let admitted = commit_prepared(state, id.clone(), input, prepared);
    state.queue = queue; state.resume_queued = resume;
    admitted?;
    let receipt = begin(state, &id)?;
    let mut message = json!({"role":"user","content":super::queue::prompt_content(&text,&images),
        "authorship":if state.child_limits.is_some(){"machine_context"}else{"human"},
        "timestamp":chrono::Utc::now().timestamp_millis(),
        "admission":{"admissionId":id,"operationId":receipt["operationId"]}});
    if let Some(origin) = origin {
        if origin.sender_kind == ox_protocol::prompt::SenderKind::Agent { message["authorship"] = json!("machine_context"); }
        message["prompt_origin"] = json!(origin);
    }
    state.session.append_message(message).map_err(|error|error.to_string())?;
    Ok(receipt)
}

pub(super) fn ordinary(state: &mut AgentState, text: String, images: Vec<Value>,
    streaming_behavior: Option<StreamingBehavior>,
    reply: tokio::sync::oneshot::Sender<Result<Value, String>>) {
    ordinary_with_id(state, None, text, images, streaming_behavior, reply)
}

pub(super) fn ordinary_with_id(state: &mut AgentState, id: Option<String>, text: String, images: Vec<Value>,
    streaming_behavior: Option<StreamingBehavior>,
    reply: tokio::sync::oneshot::Sender<Result<Value, String>>) {
    let id = id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let input = Input::Rpc { text, images, streaming_behavior };
    let prepared = match prepare_input(state, &input) {
        Ok(prepared) => prepared,
        Err(error) => { let _ = reply.send(Err(error)); return; }
    };
    let session = state.session.header["id"].as_str().unwrap_or_default().to_owned();
    let finish = move |state: &mut AgentState, prepared: Prepared| {
        validate_target(state, &session)?;
        let receipt = commit_prepared(state, id, input, prepared)?;
        let mut data = state.queue.snapshot();
        data["sessionGeneration"] = json!(state.generation);
        data["disposition"] = json!("queued");
        data["admissionId"] = receipt["admissionId"].clone();
        data["admission"] = receipt;
        Ok(data)
    };
    if prepared.images.is_empty() {
        let _ = reply.send(finish(state, prepared));
    } else {
        super::image_admission::stage(state, prepared.text.clone(), prepared.images.clone(), Box::new(move |state, result| {
            let result = result.and_then(|images| {
                let mut prepared = prepared; prepared.images = images;
                finish(state, prepared)
            });
            let _ = reply.send(result); None
        }));
    }
}

fn commit_states(state: &mut AgentState, mut receipts: Vec<Receipt>) -> Result<(), String> {
    if receipts.is_empty() { return Ok(()); }
    let cursor = next_cursor(&state.session)?;
    for receipt in &mut receipts { receipt.cursor = cursor.clone(); }
    state.session.append("admission_state", json!({"schema":SCHEMA,"sessionId":cursor.session_id,"receipts":receipts}))
        .map_err(|e| e.to_string())?;
    for receipt in receipts {
        let entry = state.admissions.entries.get_mut(&receipt.admission_id).ok_or("admission transition without intent")?;
        if !matches!(receipt.state, Phase::Queued | Phase::Paused | Phase::Running) { entry.prepared = None; }
        entry.receipt = receipt;
    }
    Ok(())
}

pub(crate) fn query(state: &AgentState, id: &str) -> Result<Value, String> {
    validate_id(id)?;
    if let Some(entry) = state.admissions.entries.get(id) { return Ok(entry.receipt.value()); }
    if state.admissions.compacted > 0 {
        if let Some((_, receipt)) = journal_receipt(&state.session, id) { return Ok(receipt); }
    }
    if let Some(entry) = state.session.entries().iter().rev().find(|entry|
        entry["type"] == "prompt_submission" && entry["durability"] == "record_only"
            && entry["origin"]["message_id"] == id) {
        return Ok(json!({"admissionId":null,"originMessageId":id,"sessionId":state.session.header["id"],
            "entryId":entry["id"],"state":"historical","durability":"record_only",
            "retryAdvice":"historical_record_is_not_recoverable","effectUncertain":true}));
    }
    Err("AdmissionNotFound".into())
}

pub(crate) fn list(state: &AgentState, after: Option<&str>, limit: usize) -> Result<Value, String> {
    if let Some(after) = after { validate_id(after)?; }
    let limit = limit.clamp(1, MAX_PAGE);
    let mut candidates = state.admissions.entries.iter().filter(|(id, _)| after.is_none_or(|after| id.as_str() > after));
    let page: Vec<_> = candidates.by_ref().take(limit).map(|(_, entry)| entry.receipt.value()).collect();
    let next = if candidates.next().is_some() { page.last().map(|receipt| receipt["admissionId"].clone()) } else { None };
    Ok(json!({"admissions":page,"next":next,"sessionId":state.session.header["id"]}))
}

pub(crate) fn change(state: &mut AgentState, id: &str, action: Action) -> Result<Value, String> {
    if action == Action::Read { return query(state, id); }
    validate_id(id)?;
    let entry = state.admissions.entries.get(id).ok_or("AdmissionNotFound: historical records cannot resume")?.clone();
    let mut receipt = entry.receipt;
    let mut queue = state.queue.clone();
    match action {
        Action::Read => unreachable!(),
        Action::Resume => {
            if state.shutdown { return Err("resume unavailable during drain".into()); }
            if receipt.state != Phase::Paused { return Ok(receipt.value()); }
            let prepared = entry.prepared.ok_or("recoverable admission payload unavailable")?;
            queue_prepared(&mut queue, id, &prepared)?;
            receipt.state = Phase::Queued;
        }
        Action::Cancel => {
            if matches!(receipt.state, Phase::Cancelled | Phase::Completed) { return Ok(receipt.value()); }
            if receipt.state == Phase::Running {
                state.abort = true;
                return query(state, id);
            }
            queue.remove_admission(id);
            receipt.effect_uncertain |= receipt.state == Phase::Uncertain;
            receipt.state = Phase::Cancelled;
            receipt.outcome = Some(json!({"reason":"explicit_cancel","effectsReconciled":!receipt.effect_uncertain}));
        }
    }
    commit_states(state, vec![receipt])?;
    state.queue = queue;
    if action == Action::Resume { state.resume_queued = true; }
    query(state, id)
}

pub(crate) fn begin(state: &mut AgentState, id: &str) -> Result<Value, String> {
    if !can_begin(state, id)? { return Err("accepted resources differ from the active turn; keep admission queued".into()); }
    let mut receipt = state.admissions.entries.get(id).ok_or("queued admission missing")?.receipt.clone();
    if receipt.state != Phase::Queued { return Err("queued admission is not eligible to run".into()); }
    receipt.state = Phase::Running;
    receipt.operation_id = Some(uuid::Uuid::new_v4().to_string());
    let baseline = Baseline::capture(&state.session);
    commit_states(state, vec![receipt])?;
    if let Some(entry) = state.admissions.entries.get_mut(id) { entry.baseline = Some(baseline); }
    query(state, id)
}

pub(super) fn running_resources(state: &AgentState) -> Option<&super::resources::Accepted> {
    state.admissions.entries.values().filter(|entry| entry.receipt.state == Phase::Running)
        .find_map(|entry| entry.prepared.as_ref().and_then(|prepared| prepared.resources.as_ref()))
}

pub(super) fn can_begin(state: &AgentState, id: &str) -> Result<bool, String> {
    let entry = state.admissions.entries.get(id).ok_or("queued admission missing")?;
    let resources = entry.prepared.as_ref().and_then(|prepared| prepared.resources.as_ref());
    Ok(running_resources(state).is_none_or(|active| Some(active) == resources))
}

pub(crate) fn finish(state: &mut AgentState, error: Option<&str>) -> Result<(), String> {
    let whole = state.session.uncertain_tools() || state.session.has_unresolved_custody();
    let last_message = state.session.entries().iter().rev().find(|entry|
        entry["type"] == "message" && entry["message"]["role"] == "assistant").map(|entry| entry["id"].clone());
    let error = error.map(|error| error.chars().take(1024).collect::<String>());
    let pause_queued = error.is_some() || state.abort;
    let paused_ids: Vec<_> = state.queue.admission_ids().into_iter().filter(|_| pause_queued).map(str::to_owned).collect();
    let receipts = state.admissions.entries.values().filter(|entry| entry.receipt.state == Phase::Running
        || paused_ids.contains(&entry.receipt.admission_id))
        .map(|entry| {
            let mut receipt = entry.receipt.clone();
            if receipt.state == Phase::Queued {
                receipt.state = Phase::Paused;
                receipt.outcome = Some(json!({"reason":"execution_not_started","error":error}));
            } else {
                let (uncertain, inherited_custody, inherited_tools, known) = entry.baseline.as_ref()
                    .map_or((whole, 0, 0, false), |baseline| baseline.settle(&state.session));
                receipt.state = if uncertain { Phase::Uncertain } else { Phase::Completed };
                receipt.effect_uncertain = uncertain;
                receipt.outcome = Some(json!({"error":error,"lastAssistantEntryId":last_message,
                    "aborted":state.abort,"effectsReconciled":!uncertain,
                    "inheritedCustody":inherited_custody,"inheritedTools":inherited_tools,
                    "effectAttribution":if known { "admission" } else { "unknown" }}));
            }
            receipt
        }).collect();
    commit_states(state, receipts)?;
    for id in paused_ids { state.queue.remove_admission(&id); }
    let starts_next = [ox_queue::Kind::Steering, ox_queue::Kind::FollowUp].into_iter()
        .any(|kind| state.queue.pending(kind) > 0 && ox_queue::starts_operation_when_idle(kind));
    if !pause_queued && starts_next { state.resume_queued = true; }
    Ok(())
}

pub(crate) fn clear_queue(state: &mut AgentState) -> Result<Value, String> {
    let receipts = state.queue.admission_ids().into_iter().filter_map(|id| {
        let mut receipt = state.admissions.entries.get(id)?.receipt.clone();
        receipt.state = Phase::Cancelled;
        receipt.outcome = Some(json!({"reason":"queue_cleared","effectsReconciled":true}));
        Some(receipt)
    }).collect();
    commit_states(state, receipts)?;
    state.resume_queued = false;
    Ok(state.queue.clear())
}

