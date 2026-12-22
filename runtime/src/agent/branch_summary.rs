use super::{r#loop::{control, emit}, state::AgentState, types::{EngineCommand, EngineEvent}};
use crate::{ai::client::{Client, Request}, session::navigation::Branch, Result};
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use tokio::sync::{mpsc, oneshot};

pub async fn stage(state: &mut AgentState, client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>, output: &mpsc::Sender<EngineEvent>,
    target: String, label: Option<String>, instructions: Option<String>, reply: oneshot::Sender<Result<Value>>) {
    while state.storage_jobs.join_next().await.is_some() {}
    let prepared = prepare(state, &target, label, instructions.as_deref());
    let (branch, request) = match prepared {
        Ok(prepared) => prepared,
        Err(error) => { let _ = reply.send(Err(error)); return; }
    };
    state.changing = true;
    state.running = true;
    state.abort = false;
    let source = state.session.leaf_id().map(str::to_owned);
    let generation = state.generation;
    let result = if let Some(request) = request {
        if !emit(state, commands, output, EngineEvent::BranchSummaryStart).await {
            Err("branch summary cancelled".into())
        } else {
            let (dispatch, mut receipts) = mpsc::channel(4);
            let task = crate::ai::summary::collect_with_dispatch(client, request, dispatch);
            tokio::pin!(task);
            loop {
                if state.abort || state.shutdown { break Err("branch summary cancelled".into()); }
                let drain_deadline = super::drain::deadline(state);
                tokio::select! {
                    _ = super::drain::wait_deadline(drain_deadline) => super::drain::poll(state),
                    result = &mut task => break result.map(Some),
                    Some((receipt, acknowledge)) = receipts.recv() => {
                        if let Err(error) = super::auth_dispatch::record(state, commands, output, receipt, acknowledge).await {
                            break Err(error);
                        }
                    }
                    command = commands.recv() => {control(state, command);if !super::r#loop::flush_canonical(state,commands,output).await{break Err("branch summary output closed".into());}},
                    update=state.subagents.updates.recv()=>{if let Some(update)=update{if let Err(error)=state.subagents.apply(&mut state.session,update){break Err(error);}if !super::r#loop::flush_canonical(state,commands,output).await{break Err("branch summary output closed".into());}}},
                }
            }
        }
    } else { Ok(None) };
    state.running = false;
    let _ = emit(state, commands, output, EngineEvent::BranchSummaryEnd).await;
    let result = result.and_then(|summary| {
        if state.abort || state.shutdown { return Err("branch summary cancelled".into()); }
        if state.generation != generation {
            return Err("session changed during branch summary".into());
        }
        Ok(match summary {
            Some(summary) => branch.with_summary(source.ok_or("missing source branch")?, summary.text, summary.usage),
            None => branch,
        })
    });
    match result {
        Ok(branch) => state.pending = Some(super::session_change::Pending {
            cancelled:false, session:None, cwd:state.cwd.clone(), draft:branch.draft.clone(),
            branch:Some(branch), reply,
        }),
        Err(error) => {
            state.changing = false;
            let _ = reply.send(Err(error.into()));
        }
    }
}

fn prepare(state: &AgentState, target: &str, label: Option<String>, instructions: Option<&str>) -> Result<(Branch, Option<Request>)> {
    let branch = Branch::prepare(&state.session, target, label)?;
    let index: HashMap<_, _> = state.session.entries().iter().filter_map(|entry|
        entry["id"].as_str().map(|id| (id, entry))).collect();
    let mut ancestors = HashSet::new();
    let mut cursor = branch.destination();
    while let Some(id) = cursor {
        if !ancestors.insert(id) { return Err("cycle in destination branch".into()); }
        cursor = index.get(id).and_then(|entry| entry["parentId"].as_str());
    }
    let active = state.session.active_entries();
    let start = active.iter().rposition(|entry| entry["id"].as_str().is_some_and(|id| ancestors.contains(id)))
        .map_or(0, |position| position + 1);
    let messages = crate::session::context::from_entries(active[start..].to_vec());
    let conversation = crate::session::compaction::serialize::conversation(messages)?;
    if conversation.trim().is_empty() { return Ok((branch, None)); }
    if state.provider_model.is_none() { return Err("No provider model configured for branch summary".into()); }
    if instructions.is_some_and(|text| text.len() > 64 * 1024) { return Err("summary instructions exceed64KiB".into()); }
    Ok((branch, Some(Request {
        session_id:state.session.header["id"].as_str().map(str::to_owned),
        auth_policy:state.auth_policy.clone(), auth_dispatch:state.auth_dispatch,
        http:state.http, max_output_tokens:Some(4096),
        messages:vec![json!({"role":"system","content":"Summarize this departing conversation branch for continuation on another branch. Preserve decisions, work completed, file changes, constraints, unresolved issues and next steps. Do not continue the conversation or call tools."}),
            json!({"role":"user","content":format!("{}\n\n<conversation>\n{}\n</conversation>", instructions.unwrap_or(""), conversation)})],
        ..Default::default()
    })))
}
