use super::{state::AgentState, subagents::Request};
use ox_protocol::management::{self as m, ActionKind, Freshness, Status};
use serde_json::{json, Value};

pub fn dispatch(state: &mut AgentState, request: &Value) -> Option<Result<Value, String>> {
    match request["op"].as_str()? {
        "management_observe" => Some((|| {
            let query = serde_json::from_value(request["query"].clone()).map_err(|e| e.to_string())?;
            let mut snapshot = observe(state, query)?;
            for task in &mut snapshot.tasks { task.current = task.parent.is_none() && request["_observer"] != true; }
            serde_json::to_value(snapshot).map_err(|e| e.to_string())
        })()),
        "management_action" => Some((|| {
            let action = serde_json::from_value(request["action"].clone()).map_err(|e| e.to_string())?;
            serde_json::to_value(act(state, action)).map_err(|e| e.to_string())
        })()),
        _ => None,
    }
}

const NATIVE_PROVIDER: &str = "ox";
const NATIVE_FLAVOR: &str = "v0";

pub(super) fn native_session_target(header: &Value) -> Option<Value> {
    if header["runtime"] != NATIVE_PROVIDER { return None; }
    let id = header["id"].as_str().filter(|id| !id.is_empty())?;
    Some(json!({"provider":NATIVE_PROVIDER,"flavor":NATIVE_FLAVOR,"native_id":id}))
}

fn target(state: &AgentState, id: &str) -> m::Target {
    m::Target { owner: format!("ox-runtime:{}", state.session.header["id"].as_str().unwrap_or_default()),
        provider: NATIVE_PROVIDER.into(), flavor: NATIVE_FLAVOR.into(), session_id: id.into() }
}
fn generation(state: &AgentState) -> String {
    format!("{}:{}", state.management_incarnation, state.generation)
}
fn revision(state: &AgentState) -> String {
    match state.session.management_revision() {
        Some(bytes) => format!("{}:journal-bytes:{bytes}", generation(state)),
        None => format!("{}:source-revision-unavailable", generation(state)),
    }
}
fn now() -> u64 { chrono::Utc::now().timestamp_millis().max(0) as u64 }
fn capabilities(allowed: &[ActionKind]) -> Vec<m::Capability> {
    [ActionKind::Open, ActionKind::New, ActionKind::Send, ActionKind::Steer,
        ActionKind::Interrupt, ActionKind::Resume, ActionKind::Close, ActionKind::Respond, ActionKind::CancelQueued]
        .into_iter().map(|action| m::Capability { action, available: allowed.contains(&action),
            reason: (!allowed.contains(&action)).then(|| "unsupported or unavailable in this owner state".into()) }).collect()
}
const HISTORY_WINDOW: usize = 256;
const CHILD_TAIL_BYTES: u64 = 256 * 1024;
const CHILD_TAIL_RECORDS: usize = 1024;

#[derive(Default)]
pub(crate) struct Reads {
    agents: std::collections::HashMap<std::path::PathBuf, ((u64, u64, u64), std::sync::Arc<ox_protocol::canonical::agents::State>)>,
    usage: std::collections::HashMap<std::path::PathBuf, ((u64, u64, u64), String, Option<m::Usage>)>,
}

fn reads(state: &AgentState) -> std::sync::MutexGuard<'_, Reads> {
    state.management_reads.lock().unwrap_or_else(|error| error.into_inner())
}

fn version(metadata: &std::fs::Metadata) -> Option<(u64, u64, u64)> {
    #[cfg(unix)]
    let identity = { use std::os::unix::fs::MetadataExt; (metadata.dev(), metadata.ino()) };
    #[cfg(not(unix))]
    let identity = {
        let created = metadata.created().ok()?.duration_since(std::time::UNIX_EPOCH).ok()?;
        (created.as_secs(), u64::from(created.subsec_nanos()))
    };
    Some((identity.0, identity.1, metadata.len()))
}

fn child_usage(state: &AgentState, id: &str, attempt: &str) -> Option<m::Usage> {
    use std::io::{Read, Seek, SeekFrom};
    let path = super::subagents::child_path(&state.session, id);
    let mut file = std::fs::File::open(&path).ok()?;
    let metadata = file.metadata().ok()?;
    let current = version(&metadata);
    let kept = reads(state).usage.get(&path)
        .filter(|(read, read_attempt, _)| Some(*read) == current && read_attempt.as_str() == attempt)
        .map(|(_, _, usage)| usage.clone());
    if let Some(usage) = kept { return usage; }
    let len = metadata.len();
    let start = len.saturating_sub(CHILD_TAIL_BYTES);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut bytes = Vec::new();
    file.take(len - start).read_to_end(&mut bytes).ok()?;
    if bytes.len() as u64 != len - start { return None; }
    let usage = tail_usage(&bytes, start, len, id, attempt);
    if let Some(current) = current { reads(state).usage.insert(path, (current, attempt.to_owned(), usage.clone())); }
    usage
}

fn tail_usage(bytes: &[u8], start: u64, len: u64, id: &str, attempt: &str) -> Option<m::Usage> {
    use ox_protocol::canonical::{self, journal::{Event, Record}};
    let mut partial = bytes.last() != Some(&b'\n');
    let end = bytes.iter().rposition(|byte| *byte == b'\n')? + 1;
    let begin = if start > 0 { bytes.iter().position(|byte| *byte == b'\n')? + 1 } else { 0 };
    let mut entries = Vec::new();
    let mut bound = false;
    for line in bytes[begin..end].split_inclusive(|byte| *byte == b'\n').rev().take(CHILD_TAIL_RECORDS) {
        let record = Record::from_line(line).ok()?;
        if record.session_id != id { return None; }
        if let Event::Lifecycle { name, payload } = &record.body {
            if name == "agent_executor" {
                if payload["attempt_id"].as_str() != Some(attempt) { return None; }
                bound = true;
                break;
            }
        }
        let entry = match &record.body {
            Event::MessageRecorded { message, metadata, .. } => Some(json!({"type":"message", "message":canonical::restore_message(message, metadata)})),
            Event::StateRecorded { name, value } if matches!(name.as_str(), "usage" | "compaction" | "branch_summary" | "handoff") => {
                let mut entry = value.clone();
                entry.as_object_mut()?.insert("type".into(), json!(name));
                Some(entry)
            }
            _ => None,
        };
        if let Some(entry) = entry {
            if entries.len() < HISTORY_WINDOW { entries.push(entry); } else { partial = true; }
        }
    }
    if !bound { return None; }
    entries.reverse();
    let usage = crate::session::usage::archive_totals(&entries);
    (usage["usageAvailable"] == true).then(|| m::Usage {
        tokens: usage["tokens"]["total"].as_u64(), includes_descendants: Some(false),
        input: usage["tokens"]["input"].as_u64(), output: usage["tokens"]["output"].as_u64(),
        cache_read: usage["tokens"]["cacheRead"].as_u64(), cache_write: usage["tokens"]["cacheWrite"].as_u64(),
        complete: !partial && usage["usageComplete"] == true,
        source: format!("canonical child attempt {attempt}; latest executor incarnation; journal bytes {len}; newest 256 message/usage entries within 256 KiB/1024 records; excludes prior attempts and descendants"),
        ..Default::default()
    })
}

fn bounded_preview(text: &str) -> String {
    text.chars().take(2048).filter(|c| !c.is_control()).take(m::MAX_PREVIEW).collect()
}

fn message_preview(entries: &[&Value], role: &str) -> Option<String> {
    let message = &entries.iter().find(|e| e["message"]["role"] == role)?["message"];
    let content = &message["content"];
    if let Some(text) = content.as_str() { return Some(bounded_preview(text)); }
    Some(content.as_array()?.iter().take(HISTORY_WINDOW).filter(|b| b["type"] == "text")
        .filter_map(|b| b["text"].as_str()).flat_map(str::chars)
        .take(2048).filter(|c| !c.is_control()).take(m::MAX_PREVIEW).collect())
}
pub(super) fn root(state: &AgentState) -> m::Task {
    let recent = state.session.management_recent_entries(HISTORY_WINDOW);
    let archive = state.session.entries();
    let partial = archive.len() > HISTORY_WINDOW;
    let window = &archive[archive.len().saturating_sub(HISTORY_WINDOW)..];
    let id = state.session.header["id"].as_str().unwrap_or_default();
    let target = target(state, id);
    let turn_id = state.session.management_turn_id().map(str::to_owned);
    let mut attention = Vec::new();
    if let Some(pending) = &state.pending_user_input {
        attention.push(pending.attention.clone());
    }
    if let Some((request_id, None)) = &state.pending_approval {
        attention.push(m::Attention { target: target.clone(), request_id: request_id.clone(),
            connection_id: state.management_incarnation.clone(), turn_id: turn_id.clone(),
            kind: "execution_approval".into(), preview: "Execution approval requires a decision".into(),
            response_form: None });
    }
    for pending in state.subagents.management_approvals() {
        if let Some(id) = pending["id"].as_str() {
            attention.push(m::Attention { target: target.clone(), request_id: id.into(),
                connection_id: state.management_incarnation.clone(), turn_id: turn_id.clone(),
                kind: "child_execution_approval".into(), preview: m::preview(&format!("Child {} attempt {} requires approval", pending["child_id"], pending["attempt_id"])),
                response_form: None });
        }
    }
    attention.extend(state.subagents.human_inputs.attention(&target, None));
    let busy = state.has_in_flight_work();
    let mut allowed = vec![ActionKind::Open];
    if state.running && !state.direct_bash && !state.changing && !state.compacting && turn_id.is_some() { allowed.push(ActionKind::Steer); }
    if state.running && turn_id.is_some() { allowed.push(ActionKind::Interrupt); }
    if !attention.is_empty() { allowed.push(ActionKind::Respond); }
    let usage = crate::session::usage::archive_totals(window);
    let usage = (usage["usageAvailable"] == true).then(|| m::Usage {
        tokens: usage["tokens"]["total"].as_u64(), includes_descendants: Some(false),
        input: usage["tokens"]["input"].as_u64(), output: usage["tokens"]["output"].as_u64(),
        cache_read: usage["tokens"]["cacheRead"].as_u64(), cache_write: usage["tokens"]["cacheWrite"].as_u64(),
        complete: !partial && usage["usageComplete"] == true,
        source: if partial { "partial: newest 256 canonical root entries; excludes older entries and descendants" }
            else { "canonical root archive recorded usage; excludes descendants" }.into(), ..Default::default()
    });
    let mut task = m::Task {
        target, title: state.session.management_title().map(bounded_preview).unwrap_or_else(|| "OX session".into()),
        status: if !attention.is_empty() { Status::NeedsYou } else if busy { Status::Working } else { Status::Ready },
        raw_status: Some(if busy { "active" } else { "idle" }.into()),
        freshness: Freshness::Live, observed_at_ms: Some(now()), loaded: Some(true),
        cwd: Some(state.cwd.to_string_lossy().into_owned()),
        model: state.provider_model.as_ref().and_then(|v| v["id"].as_str()).map(str::to_owned),
        prompt: message_preview(&recent, "user"), preview: message_preview(&recent, "assistant"), usage,
        capabilities: capabilities(&allowed), attention, generation: Some(generation(state)), turn_id,
        source_revision: Some(revision(state)), ..Default::default()
    };
    task.source_updated_at = std::fs::metadata(&state.session.path).ok().and_then(|metadata| metadata.modified().ok())
        .map(|updated| chrono::DateTime::<chrono::Utc>::from(updated).to_rfc3339());
    task.bound(); task
}
fn child(state: &AgentState, id: &str) -> Result<m::Task, String> {
    let native = state.session.agent_state().children.get(id).ok_or("unknown child")?;
    let admission = state.session.agent_state().requests.get(&native.request_id).ok_or("child admission missing")?;
    let current_task = native.resumes.values()
        .find(|resume| resume.attempt_id == native.attempt_id)
        .map_or(admission.spec.task.as_str(), |resume| resume.task.as_str());
    let running = native.status == ox_protocol::canonical::agents::Status::Running;
    let closed = native.closed;
    let uncertain = state.subagents.management_custody_uncertain(&state.session, id)?;
    let mut allowed = if uncertain || closed { vec![] } else if running { vec![ActionKind::Send, ActionKind::Interrupt] }
        else { vec![ActionKind::Resume, ActionKind::Close] };
    let mut attention: Vec<_> = state.subagents.management_child_approvals(id, &native.attempt_id).into_iter().map(|request_id| m::Attention {
        target: target(state, id), request_id, connection_id: state.management_incarnation.clone(),
        turn_id: Some(native.attempt_id.clone()), kind: "child_execution_approval".into(),
        preview: "Child execution requires an owner decision".into(),
        response_form: None,
    }).collect();
    attention.extend(state.subagents.human_inputs.attention(&target(state, id), Some((id, &native.attempt_id))));
    if !uncertain && running && !attention.is_empty() { allowed.push(ActionKind::Respond); }
    let mut task = m::Task {
        target: target(state, id), parent: Some(target(state, state.session.header["id"].as_str().unwrap_or_default())),
        relation_kind: Some("runtime_child".into()),
        title: m::preview(current_task), prompt: Some(m::preview(current_task)),
        preview: native.outcome.as_deref().map(m::preview),
        status: if uncertain { Status::Unknown } else if !attention.is_empty() { Status::NeedsYou } else if running { Status::Working } else { Status::Inactive },
        raw_status: Some(if closed { "closed".into() } else { serde_json::to_value(&native.status).ok().and_then(|v|v.as_str().map(str::to_owned)).unwrap_or_else(||"unknown".into()) }),
        freshness: Freshness::Live, observed_at_ms: Some(now()), loaded: (!uncertain).then_some(running),
        model: Some(admission.spec.model.clone()), capabilities: capabilities(&allowed), attention,
        generation: Some(generation(state)), turn_id: Some(native.attempt_id.clone()),
        usage: child_usage(state, id, &native.attempt_id),
        source_revision: Some(revision(state)), ..Default::default()
    };
    task.bound(); Ok(task)
}

fn recorded(state: &AgentState, agents: &ox_protocol::canonical::agents::State, parent: &str, id: &str) -> Option<m::Task> {
    let native = agents.children.get(id)?;
    let admission = agents.requests.get(&native.request_id)?;
    let current_task = native.resumes.values()
        .find(|resume| resume.attempt_id == native.attempt_id)
        .map_or(admission.spec.task.as_str(), |resume| resume.task.as_str());
    let running = native.status == ox_protocol::canonical::agents::Status::Running && !native.closed;
    let mut task = m::Task {
        target: target(state, id), parent: Some(target(state, parent)),
        relation_kind: Some("runtime_child".into()),
        title: m::preview(current_task), prompt: Some(m::preview(current_task)),
        preview: native.outcome.as_deref().map(m::preview),
        status: if running { Status::Working } else { Status::Inactive },
        raw_status: Some(if native.closed { "closed".into() } else { serde_json::to_value(&native.status).ok().and_then(|v|v.as_str().map(str::to_owned)).unwrap_or_else(||"unknown".into()) }),
        freshness: Freshness::Live, observed_at_ms: Some(now()), loaded: Some(running),
        model: Some(admission.spec.model.clone()), capabilities: capabilities(&[]),
        generation: Some(generation(state)), turn_id: Some(native.attempt_id.clone()),
        source_revision: Some(revision(state)), ..Default::default()
    };
    task.bound(); Some(task)
}

fn descendants(state: &AgentState) -> Vec<m::Task> {
    let mut found = Vec::new();
    let mut parents: std::collections::VecDeque<String> = state.session.agent_state().children.keys().cloned().collect();
    let mut seen = std::collections::BTreeSet::new();
    while let Some(parent) = parents.pop_front() {
        if !seen.insert(parent.clone()) { continue; }
        let Some(agents) = child_agents(state, &parent) else { continue; };
        for id in agents.children.keys() {
            if let Some(task) = recorded(state, &agents, &parent, id) { found.push(task); }
            parents.push_back(id.to_string());
        }
    }
    found
}

fn child_agents(state: &AgentState, id: &str) -> Option<std::sync::Arc<ox_protocol::canonical::agents::State>> {
    let path = super::subagents::child_path(&state.session, id);
    let current = std::fs::metadata(&path).ok().and_then(|metadata| version(&metadata));
    let kept = reads(state).agents.get(&path).filter(|(read, _)| Some(*read) == current).map(|(_, agents)| agents.clone());
    if kept.is_some() { return kept; }
    let agents = std::sync::Arc::new(crate::session::tree::Session::read_snapshot(&path).ok()?.agent_state().clone());
    if let Some(current) = current { reads(state).agents.insert(path, (current, agents.clone())); }
    Some(agents)
}

pub(super) fn detail(state: &AgentState, selected: &m::Target) -> Result<m::Task, String> {
    let root_id = state.session.header["id"].as_str().ok_or("root identity missing")?;
    if *selected != target(state, &selected.session_id) { return Err("foreign target owner".into()); }
    Ok(if selected.session_id == root_id { root(state) }
        else if state.session.agent_state().children.contains_key(&selected.session_id) { child(state, &selected.session_id)? }
        else { descendants(state).into_iter().find(|task| task.target.session_id == selected.session_id).ok_or("unknown child")? })
}

const PAGE: usize = 32;

pub fn observe(state: &AgentState, query: m::Query) -> Result<m::Snapshot, String> {
    let root_id = state.session.header["id"].as_str().ok_or("root identity missing")?;
    let mut snapshot = m::Snapshot { scope: format!("OXv0 root {root_id} and its durable descendants"),
        total_roots: Some(1), loaded_roots: Some(1), freshness: Freshness::Live,
        observed_at_ms: Some(now()), source_revision: Some(revision(state)), ..Default::default() };
    if state.session.entries().len() > HISTORY_WINDOW {
        snapshot.warnings.push("Usage inspects newest 256 entries; previews inspect newest 256 active ancestors. Older data is omitted, usage is partial.".into());
    }
    match query {
        m::Query::Detail { target: selected, cursor } => {
            let mut task = detail(state, &selected)?;
            let mut attention: Vec<_> = std::mem::take(&mut task.attention).into_iter()
                .filter(|item| cursor.as_ref().is_none_or(|cursor| item.request_id > *cursor)).collect();
            attention.sort_by(|a, b| a.request_id.cmp(&b.request_id));
            if attention.len() > PAGE {
                attention.truncate(PAGE);
                snapshot.next_cursor = attention.last().map(|item| item.request_id.clone());
            }
            task.attention = attention;
            snapshot.tasks.push(task);
        }
        m::Query::List { cursor, limit } => {
            let limit = limit.clamp(1, PAGE);
            let mut rows: Vec<(String, Option<m::Task>)> = std::iter::once((root_id.to_owned(), None))
                .chain(state.session.agent_state().children.keys().map(|id| (id.clone(), None)))
                .chain(descendants(state).into_iter().map(|task| (task.target.session_id.clone(), Some(task))))
                .filter(|(id, _)| cursor.as_ref().is_none_or(|cursor| id > cursor)).collect();
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            if rows.len() > limit {
                rows.truncate(limit);
                snapshot.next_cursor = rows.last().map(|(id, _)| id.clone());
            }
            for (id, task) in rows {
                let mut task = match task { Some(task) => task, None if id == root_id => root(state), None => child(state, &id)? };
                task.attention.clear();
                snapshot.tasks.push(task);
            }
        }
        m::Query::RoleCatalog { .. } | m::Query::RolePreview { .. } => {
            return Err("role catalog and preview are served by the painter role entry for this owner".into());
        }
        m::Query::DetailMore { .. } => return Err("this owner has no bounded detail continuation".into()),
    }
    if snapshot.tasks.iter().any(|task| task.parent.is_some() && task.usage.is_none()) {
        snapshot.warnings.push("Child usage requires its current executor attempt barrier within a 256 KiB/1024-record tail; unavailable, damaged, or bounded-out evidence stays unknown. No child usage is added to the root.".into());
    }
    Ok(snapshot)
}

pub fn act(state: &mut AgentState, action: m::Action) -> m::Receipt {
    let reject = |message: &str| m::Receipt { target: action.target.clone(), action: action.action,
        outcome: m::Outcome::Rejected, message: message.into(), owner_receipt: None };
    if action.request_id.is_empty() {
        return reject("requestId required");
    }
    if action.action == ActionKind::Respond && action.attention.as_ref().is_some_and(|a| a.kind == "human_input") {
        return super::user_input::act(state, &action);
    }
    if action.action == ActionKind::Respond && action.attention.as_ref().is_some_and(|a| a.kind == "child_human_input") {
        return super::human_routes::management(state, &action);
    }
    if let Some((original, receipt)) = state.management_receipts.iter().find(|(original, _)| original.request_id == action.request_id) {
        return if original == &action { receipt.clone() } else { reject("requestId conflicts with original action") };
    }
    let digest = action_digest(&action);
    let evicted = state.management_evicted.iter().find(|(id, _)| *id == action.request_id).map(|(_, digest)| digest.clone());
    if evicted.as_ref().is_some_and(|original| *original != digest) { return reject("requestId conflicts with original action"); }
    let result = perform(state, &action);
    let mut receipt = m::Receipt { target: action.target.clone(), action: action.action,
        outcome: if result.is_ok() { m::Outcome::Accepted } else { m::Outcome::Rejected },
        message: match &result { Ok(_) => "Owner accepted the action; observe for its outcome".into(), Err(error) => error.clone() },
        owner_receipt: result.ok().map(|v| {
            let data = v.to_string();
            json!({"requestId":action.request_id,"sourceRevision":revision(state),
                "data":if data.len() <= 8192 { Some(data) } else { None },
                "detailBoundBytes":8192}).to_string()
        }) };
    if evicted.is_some() {
        receipt.message = format!("Original receipt no longer retained; current owner answer: {}", receipt.message);
        let mut marked = receipt.owner_receipt.as_deref().and_then(|text| serde_json::from_str::<Value>(text).ok())
            .unwrap_or_else(|| json!({"requestId":action.request_id}));
        marked["receiptEvicted"] = json!(true);
        marked["originalUnknown"] = json!(true);
        receipt.owner_receipt = Some(marked.to_string());
        state.management_evicted.retain(|(id, _)| *id != action.request_id);
    }
    if state.management_receipts.len() >= RECEIPTS {
        let (oldest, _) = state.management_receipts.remove(0);
        state.management_evicted.push_back((oldest.request_id.clone(), action_digest(&oldest)));
        while state.management_evicted.len() > EVICTED { state.management_evicted.pop_front(); }
    }
    state.management_receipts.push((action, receipt.clone()));
    receipt
}

fn native_id(row: &m::Task, action: &m::Action) -> String {
    use sha2::{Digest, Sha256};
    format!("management-{:x}", Sha256::digest(json!([row.generation, action.target.session_id, action.request_id]).to_string().as_bytes()))
}

const RECEIPTS: usize = 128;
const EVICTED: usize = 4096;

fn action_digest(action: &m::Action) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(serde_json::to_vec(action).unwrap_or_default()))
}

fn perform(state: &mut AgentState, action: &m::Action) -> Result<Value, String> {
    let row = detail(state, &action.target)?;
    if action.expected_generation != row.generation || action.expected_turn_id != row.turn_id {
        return Err("stale target generation or attempt".into());
    }
    let text = || action.text.clone().filter(|s| !s.trim().is_empty()).ok_or("text required".to_string());
    if row.parent.is_none() {
        match action.action {
            ActionKind::Interrupt => {
                let (reply, mut received) = tokio::sync::oneshot::channel();
                super::r#loop::control(state, Some(super::types::EngineCommand::Abort { reply }));
                received.try_recv().map_err(|_| "abort owner did not acknowledge")?;
                Ok(json!({"abort_requested":true}))
            }
            ActionKind::Steer => {
                let text = text()?;
                let (reply, mut received) = tokio::sync::oneshot::channel();
                super::r#loop::control(state, Some(super::types::EngineCommand::Enqueue { text, follow_up: false,
                    admission_id: Some(native_id(&row, action)), reply }));
                received.try_recv().map_err(|_| "steer owner did not acknowledge")?
            }
            ActionKind::Respond => {
                let attention = action.attention.as_ref().ok_or("captured attention required")?;
                if !row.attention.contains(attention) { return Err("stale attention binding".into()); }
                let allow = match action.text.as_deref() { Some("approve") => true, Some("deny") => false, _ => return Err("response must be approve or deny".into()) };
                super::execution::decide(state, &attention.request_id, allow)
            }
            _ => Err("unsupported root action".into()),
        }
    } else {
        if action.action == ActionKind::Respond {
            let attention = action.attention.as_ref().ok_or("captured attention required")?;
            if !row.attention.contains(attention) { return Err("stale child attention binding".into()); }
            let allow = match action.text.as_deref() { Some("approve") => true, Some("deny") => false, _ => return Err("response must be approve or deny".into()) };
            return super::execution::decide(state, &attention.request_id, allow);
        }
        let child_id = action.target.session_id.clone();
        let request_id = native_id(&row, action);
        let request = match action.action {
            ActionKind::Send => Request::Send { child_id, delivery_id: request_id, text: text()? },
            ActionKind::Interrupt => Request::Cancel { child_id, request_id },
            ActionKind::Resume => Request::Resume { child_id, request_id, task: text()? },
            ActionKind::Close => Request::Close { child_id },
            _ => return Err("unsupported child action".into()),
        };
        let ceiling = state.effective_tool_policy();
        state.subagents.request(&mut state.session, &state.cwd, request, ceiling)
    }
}
