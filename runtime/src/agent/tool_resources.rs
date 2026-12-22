use super::{r#loop::{control, flush_canonical}, state::AgentState, types::{EngineCommand, EngineEvent}};
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};

pub(crate) fn retire(state: &mut AgentState) {
    super::diagnostics::retire(state);
    state.language_servers.request_shutdown();
    if let Some(owner) = state.pty_tools.take() { owner.request_shutdown(); }
    if let Some(owner) = state.mcp_tools.take() { owner.request_shutdown(); }
}

pub(crate) async fn definitions(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
) -> Result<Vec<Value>, String> {
    let policy = state.effective_tool_policy();
    if state.child_limits.is_some() { return Ok(if policy==ox_protocol::canonical::agents::ToolPolicy::None {vec![]}else{vec![super::user_input::definition()]}); }
    let sandbox = crate::tools::sandbox::Policy::from_env().map_err(|e| e.to_string())?;
    let mut tools = Vec::new();
    if !crate::resources::clean() { tools.push(super::user_input::definition()); }
    if policy.allows("bash") && !crate::resources::clean() {
        if state.pty_tools.is_none() {
            let identity = super::identity::runtime();
            let owner = crate::tools::pty::Owner {
                instance_id: identity.instance_id.clone(),
                session_id: state.session.header["id"].as_str().ok_or("session identity missing")?.into(),
                generation: state.generation,
            };
            state.pty_tools = Some(std::sync::Arc::new(crate::tools::pty::PtyManager::new(owner, Default::default())));
        }
        tools.extend(crate::tools::pty::definitions());
    }
    if policy == ox_protocol::canonical::agents::ToolPolicy::Inherit
        && sandbox == crate::tools::sandbox::Policy::Off
        && !crate::resources::clean()
    {
        if state.mcp_tools.is_none() {
            let (cancel, signal) = watch::channel(false);
            let task = crate::tools::mcp::Snapshot::load(signal);
            tokio::pin!(task);
            let snapshot = loop {
                let drain_deadline = super::drain::deadline(state);
                tokio::select! {
                    _ = super::drain::wait_deadline(drain_deadline) => super::drain::poll(state),
                    result = &mut task => break result.map_err(|e| e.to_string())?,
                    command = commands.recv(), if !state.shutdown => {
                        control(state, command);
                        if !flush_canonical(state, commands, output).await || state.abort || state.shutdown {
                            let _ = cancel.send(true);
                            let _ = (&mut task).await;
                            return Err("tool initialization cancelled".into());
                        }
                    }
                }
            };
            state.mcp_tools = Some(std::sync::Arc::new(snapshot));
        }
        tools.extend(state.mcp_tools.as_ref().expect("initialized MCP snapshot").definitions());
    }
    Ok(tools)
}

pub(crate) async fn shutdown(state: &mut AgentState) -> Result<(), String> {
    super::diagnostics::retire(state);
    let mut receipts = Vec::new();
    let language_servers = state.language_servers.shutdown().await;
    receipts.extend(language_servers.into_iter().map(|status| json!({"kind":"language_server","status":status})));
    if let Some(owner) = state.pty_tools.take() {
        receipts.extend(owner.shutdown().await);
    }
    if let Some(owner) = state.mcp_tools.take() {
        receipts.extend(owner.shutdown().await);
    }
    if !receipts.is_empty() {
        state.session.record_execution("stateful_tools_closed", json!({"schema":"ox.stateful-tools.v1","receipts":receipts}))
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}
