use super::{
    r#loop::{control, emit, flush_canonical},
    state::AgentState,
    types::{EngineCommand, EngineEvent},
};
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};

pub(super) fn source(session: &crate::session::tree::Session) -> &'static str {
    if session.entries().iter().any(|entry| entry["type"] == "message" && entry["message"]["role"] == "user") {
        "resume"
    } else {
        "startup"
    }
}

pub(super) async fn run(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
) -> Result<(), String> {
    let Some(source) = state.session_start else { return Ok(()); };
    if state.child_limits.is_some()
        || state.effective_tool_policy() != ox_protocol::canonical::agents::ToolPolicy::Inherit
        || crate::resources::clean()
        || crate::tools::sandbox::Policy::from_env().map_err(|e| e.to_string())? != crate::tools::sandbox::Policy::Off
    {
        return Ok(());
    }
    let hooks = crate::tools::extensions::Snapshot::load().hooks;
    let payload = json!({"event":"session_start","source":source,"sessionId":state.session.header["id"],
        "sessionFile":state.session.path,"cwd":state.cwd});
    let (cancel, signal) = watch::channel(false);
    let (hooks_tx, mut hooks_rx) = mpsc::channel(16);
    let run = crate::tools::hooks::run_observed(
        &hooks,
        "session_start",
        &payload,
        state.cwd.clone(),
        signal,
        state.session.header["id"].as_str().map(str::to_owned),
        None,
        Some(hooks_tx),
        std::time::Duration::from_secs(30),
    );
    tokio::pin!(run);
    let mut answers = None;
    let mut hooks_closed = false;
    while answers.is_none() || !hooks_closed {
        tokio::select! {
            command = commands.recv(), if !state.shutdown => {
                control(state, command);
                if state.canonical_output && !flush_canonical(state, commands, output).await { let _ = cancel.send(true); }
                if state.abort || state.shutdown { let _ = cancel.send(true); }
            }
            hook = hooks_rx.recv(), if !hooks_closed => match hook {
                None => hooks_closed = true,
                Some(observation) => {
                    if !state.abort && !state.shutdown && !emit(state, commands, output, EngineEvent::Hook(observation)).await {
                        let _ = cancel.send(true);
                    }
                }
            },
            result = &mut run, if answers.is_none() => answers = Some(result),
        }
    }
    if state.abort || state.shutdown {
        return Err("aborted".into());
    }
    for (hook, stdout) in answers.unwrap_or_default() {
        let text = additional_context(&stdout);
        if text.trim().is_empty() {
            continue;
        }
        state.session.append("custom_message", json!({"customType":"session_start",
            "content":format!("SessionStart hook additional context:\n{text}"),"display":false,
            "details":{"hook":hook,"source":source}})).map_err(|e| e.to_string())?;
    }
    state.session_start = None;
    Ok(())
}

fn additional_context(stdout: &str) -> String {
    serde_json::from_str::<Value>(stdout).ok()
        .and_then(|value| value["hookSpecificOutput"]["additionalContext"].as_str().map(str::to_owned))
        .unwrap_or_else(|| stdout.to_owned())
}
