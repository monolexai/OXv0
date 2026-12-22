use super::{state::AgentState, types::EngineCommand};
use ox_protocol::canonical::presentation_facts::{self, DiagnosticItemV1, DiagnosticSeverityV1,
    DiagnosticsArrivalV1, DiagnosticsEvidenceV1, DiagnosticsStatusV1};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::{BTreeMap, BTreeSet}, io::Read, path::{Path, PathBuf}, sync::Arc, time::Duration};
use tokio::{sync::mpsc, task::JoinSet};

const MAX_DOCUMENT: usize = 256 * 1024;

#[derive(Default)]
pub(crate) struct State {
    pub sender: Option<mpsc::Sender<EngineCommand>>,
    versions: BTreeMap<PathBuf, u64>,
    serial: u64,
    jobs: JoinSet<()>,
    unavailable_notices: BTreeSet<String>,
}

#[derive(Clone)]
pub struct Mutation { path: PathBuf, version: u64 }

pub struct Report {
    mutation: Mutation,
    session: String,
    journal: PathBuf,
    generation: u64,
    runtime: String,
    digest: String,
    call: String,
    server: String,
    epoch: String,
    result: Result<Value, String>,
}

fn normalized(input: &str, cwd: &Path) -> Option<PathBuf> {
    let mut path = crate::tools::paths::resolve(input, cwd).ok()?;
    let mut missing = Vec::new();
    while !path.exists() {
        missing.push(path.file_name()?.to_owned());
        path = path.parent()?.to_owned();
    }
    path = path.canonicalize().ok()?;
    for name in missing.into_iter().rev() { path.push(name); }
    Some(path)
}

pub(super) fn mutation(state: &mut AgentState, call: &Value) -> Option<Mutation> {
    if !matches!(call["name"].as_str(), Some("write" | "edit")) { return None; }
    let path = normalized(call["arguments"]["path"].as_str()?, &state.cwd)?;
    let ledger = &mut state.diagnostics;
    let version = ledger.serial.checked_add(1)?;
    ledger.serial = version;
    if ledger.versions.len() >= 512 && !ledger.versions.contains_key(&path) {
        if let Some(oldest) = ledger.versions.iter().min_by_key(|(_, version)| **version).map(|(path, _)| path.clone()) {
            ledger.versions.remove(&oldest);
        }
    }
    ledger.versions.insert(path.clone(), version);
    Some(Mutation { path, version })
}

fn snapshot(path: &Path, digest: &str) -> Option<Arc<str>> {
    let file = std::fs::File::open(path).ok()?;
    if !file.metadata().ok()?.is_file() { return None; }
    let mut bytes = Vec::new();
    file.take((MAX_DOCUMENT + 1) as u64).read_to_end(&mut bytes).ok()?;
    if bytes.len() > MAX_DOCUMENT || format!("{:x}", Sha256::digest(&bytes)) != digest { return None; }
    Some(Arc::from(String::from_utf8(bytes).ok()?))
}

fn current(state: &AgentState, report: &Report) -> bool {
    !state.shutdown && !state.changing && state.pending.is_none() && state.drain.is_none()
        && state.generation == report.generation && state.session.path == report.journal
        && state.session.header["id"].as_str() == Some(&report.session)
        && super::identity::runtime().instance_id == report.runtime
        && state.diagnostics.versions.get(&report.mutation.path) == Some(&report.mutation.version)
        && state.language_servers.epoch_owned(&report.server, &report.epoch)
        && state.session.active_entries().iter().any(|entry|
            entry["message"]["content"].as_array().is_some_and(|blocks| blocks.iter().any(|block|
                block["type"] == "toolCall" && block["id"].as_str() == Some(&report.call))))
        && snapshot(&report.mutation.path, &report.digest).is_some()
}

fn fact(report: &Report, arrival: DiagnosticsArrivalV1) -> DiagnosticsEvidenceV1 {
    let mut items = Vec::new();
    let status = if let Ok(result) = &report.result {
        for item in result["items"].as_array().into_iter().flatten() {
            let position = |key: &str, axis: &str| item["range"][key][axis].as_u64()
                .and_then(|value| u32::try_from(value).ok()).and_then(|value| value.checked_add(1));
            let Some(message) = item["message"].as_str().filter(|message| !message.is_empty() && message.len() <= 4096) else { continue; };
            items.push(DiagnosticItemV1 { line:position("start", "line"), column:position("start", "character"),
                end_line:position("end", "line"), end_column:position("end", "character"),
                severity:match item["severity"].as_u64() {Some(1)=>DiagnosticSeverityV1::Error,
                    Some(2)=>DiagnosticSeverityV1::Warning, Some(3)=>DiagnosticSeverityV1::Info,
                    Some(4)=>DiagnosticSeverityV1::Hint, _=>DiagnosticSeverityV1::Other("unspecified".into())},
                source:item["source"].as_str().filter(|value| value.len() <= 256).map(str::to_owned),
                code:match &item["code"] {Value::String(value) if value.len() <= 256=>Some(value.clone()),
                    Value::Number(value)=>Some(value.to_string()), _=>None},
                message:message.into(), raw:Some(item.to_string()) });
        }
        if result["items"].as_array().is_none_or(|raw| raw.len() != items.len()) { DiagnosticsStatusV1::Unknown }
        else if items.is_empty() {DiagnosticsStatusV1::Clean} else {DiagnosticsStatusV1::Issues}
    } else { DiagnosticsStatusV1::ServerFailed };
    DiagnosticsEvidenceV1 { tool_call_id:Some(report.call.clone()), path:report.mutation.path.to_string_lossy().into(),
        arrival, status, server:Some(report.server.clone()), items }
}

fn record(state: &mut AgentState, report: &Report, arrival: DiagnosticsArrivalV1) -> Option<Value> {
    if !current(state, report) { return None; }
    let evidence = serde_json::to_value(fact(report, arrival)).ok()?;
    let fence = json!({"schema":"ox.diagnostic-admission.v1","toolCallId":report.call,
        "path":report.mutation.path,"mutationVersion":report.mutation.version,"contentSha256":report.digest,
        "runtimeInstanceId":report.runtime,"sessionId":report.session,"sessionGeneration":report.generation,
        "producer":report.server,"producerEpoch":report.epoch,"arrival":arrival});
    if state.session.record_execution("diagnostic_admitted", fence).is_err()
        || state.session.record_execution(presentation_facts::DIAGNOSTICS, evidence.clone()).is_err() {
        state.shutdown = true; return None;
    }
    Some(evidence)
}

pub(super) fn complete(state: &mut AgentState, report: Report) {
    let _ = record(state, &report, DiagnosticsArrivalV1::Late);
    while state.diagnostics.jobs.try_join_next().is_some() {}
}

pub(super) async fn after_edit(state: &mut AgentState, commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<super::types::EngineEvent>, call: &Value, mutation: Option<Mutation>, result: &mut Value) {
    let Some(mutation) = mutation else { return; };
    if result["isError"] == true || state.abort || state.shutdown || state.child_limits.is_some() { return; }
    let receipt = &result["details"]["committedFile"];
    if receipt["path"].as_str().map(Path::new) != Some(mutation.path.as_path()) { return; }
    let Some(digest) = receipt["sha256"].as_str().filter(|value| value.len() == 64).map(str::to_owned) else { return; };
    if !state.cwd.canonicalize().ok().is_some_and(|root| mutation.path.starts_with(root)) {
        result["details"]["diagnosticsAvailability"] = json!("outside_current_workspace"); return;
    }
    while state.diagnostics.jobs.try_join_next().is_some() {}
    let path = mutation.path.clone(); let expected = digest.clone();
    let read = tokio::task::spawn_blocking(move || snapshot(&path, &expected));
    let Ok(Some(text)) = read.await else { return; };
    if !state.language_servers.owns_path(&mutation.path) {
        let path = mutation.path.clone();
        let directory = state.resources.as_ref().map(|resources| resources.agent_dir.clone());
        let discovery = tokio::task::spawn_blocking(move ||
            crate::tools::lsp::discovery::discover(&path, directory.as_deref())).await;
        let config = match discovery {
            Ok(Ok(crate::tools::lsp::discovery::Discovery::Found(config))) => config,
            Ok(Ok(crate::tools::lsp::discovery::Discovery::Unsupported)) => {
                result["details"]["diagnosticsAvailability"] = json!("unsupported_language"); return;
            },
            Ok(Ok(crate::tools::lsp::discovery::Discovery::Missing { language })) => {
                unavailable(state, result, language, &format!("No {language} language server found; diagnostics were not run.")); return;
            },
            _ => {
                unavailable(state, result, "discovery", "Language-server discovery unavailable; diagnostics were not run."); return;
            },
        };
        if state.abort || state.shutdown || state.changing || state.pending.is_some() || state.drain.is_some() {
            return;
        }
        let operation = format!("edit-{}", uuid::Uuid::new_v4());
        if state.session.record_execution("language_server_start_reserved", json!({
            "schema":"ox.language-server-control.v1", "operationId":operation, "serverId":config.id,
            "sessionGeneration":state.generation, "cwd":state.cwd, "automatic":true,
            "toolCallId":call["id"], "path":mutation.path, "mutationVersion":mutation.version,
        })).is_err() { state.shutdown = true; return; }
        let language = config.language_id.clone();
        if let Err(reason) = state.language_servers.start_automatic(&operation, config, &state.cwd) {
            unavailable(state, result, &language, &format!("Language-server diagnostics were not run: {reason}.")); return;
        }
    }
    let submitted = match state.language_servers.submit_after_start(&mutation.path, text) {
        Ok(submitted) => submitted,
        Err(reason) => {
            let language = mutation.path.extension().and_then(|extension| extension.to_str()).unwrap_or("unknown");
            unavailable(state, result, language, &format!("Language-server diagnostics unavailable: {reason}.")); return;
        },
    };
    let Some(sender) = state.diagnostics.sender.clone() else { return; };
    let mut report = Report { mutation, digest, session:state.session.header["id"].as_str().unwrap_or_default().into(),
        journal:state.session.path.clone(), generation:state.generation, runtime:super::identity::runtime().instance_id.clone(),
        call:call["id"].as_str().unwrap_or_default().into(), server:submitted.server, epoch:submitted.epoch,
        result:Err("diagnostic response unavailable".into()) };
    let mut receiver = submitted.receiver;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    loop {
        tokio::select! {
            received = &mut receiver => {
                report.result = received.unwrap_or_else(|_|Err("diagnostic producer closed".into()));
                if let Some(fact) = record(state, &report, DiagnosticsArrivalV1::Inline) {
                    result_insert(result, fact);
                }
                return;
            }
            _ = tokio::time::sleep_until(deadline) => break,
            command = commands.recv() => {
                super::r#loop::control(state, command);
                if state.canonical_output && !super::r#loop::flush_canonical(state,commands,output).await { return; }
                if state.abort || state.shutdown || state.changing { return; }
            }
        }
    }
    state.diagnostics.jobs.spawn(async move {
        report.result = receiver.await.unwrap_or_else(|_|Err("diagnostic producer closed".into()));
        let _ = sender.send(EngineCommand::DiagnosticReady { report }).await;
    });
    result["details"]["diagnosticsAvailability"] = json!("pending");

    fn result_insert(result: &mut Value, fact: Value) { result["details"]["diagnostics"] = fact; }
}

pub(super) fn retire(state: &mut AgentState) {
    state.diagnostics.versions.clear();
    state.diagnostics.jobs.abort_all();
    state.diagnostics.unavailable_notices.clear();
}

fn unavailable(state: &mut AgentState, result: &mut Value, language: &str, message: &str) {
    result["details"]["diagnosticsAvailability"] = json!("unavailable");
    if !state.diagnostics.unavailable_notices.insert(language.into()) { return; }
    result["details"]["diagnosticsUnavailable"] = json!({"language":language,"message":message});
    if let Some(content) = result["content"].as_array_mut() {
        content.push(json!({"type":"text","text":message}));
    } else if let Some(content) = result["content"].as_str() {
        result["content"] = json!(format!("{content}\n{message}"));
    }
}

