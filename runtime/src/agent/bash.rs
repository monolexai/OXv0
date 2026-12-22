use super::{r#loop::{control, emit, CAPACITY}, state::AgentState, types::{EngineCommand, EngineEvent}};
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};

pub async fn run(state: &mut AgentState, commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>, command: String, excluded: bool) -> Result<Value, String> {
    let effect_id=super::execution::admit(state,commands,output,"bash",&json!({"command":command})).await?;
    let started = std::time::Instant::now();
    let (tx, mut chunks) = mpsc::channel(CAPACITY);
    let (cancel, signal) = watch::channel(false);
    let task = crate::tools::bash::run_owned(command.clone(), state.cwd.clone(), tx, signal,
        std::time::Duration::from_secs(120), state.session.header["id"].as_str().map(str::to_owned));
    tokio::pin!(task);
    let mut finished = None;
    let mut closed = false;
    let mut text = String::new();
    let mut truncated = false;
    while !closed || finished.is_none() {
        let drain_deadline = super::drain::deadline(state);
        tokio::select! {
            _ = super::drain::wait_deadline(drain_deadline) => super::drain::poll(state),
            next = commands.recv(), if !state.shutdown => {
                control(state, next);
                if state.abort || state.shutdown { let _ = cancel.send(true); }
            }
            result = &mut task, if finished.is_none() => finished = Some(result),
            chunk = chunks.recv(), if !closed => match chunk {
                None => closed = true,
                Some(bytes) => {
                    let chunk = String::from_utf8_lossy(&bytes);
                    let mut end = chunk.len().min((256 * 1024usize).saturating_sub(text.len()));
                    while !chunk.is_char_boundary(end) { end -= 1; }
                    truncated |= end < chunk.len();
                    let delta = &chunk[..end];
                    text.push_str(delta);
                    if !delta.is_empty() && !emit(state, commands, output, EngineEvent::BashDelta(delta.into())).await {
                        let _ = cancel.send(true);
                    }
                }
            }
        }
    }
    let result = finished.expect("shell joined").map_err(|error| error.to_string())?;
    let duration_ms = started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64;
    if crate::tools::sandbox::Policy::from_env().is_ok_and(|p|p!=crate::tools::sandbox::Policy::Off) {
        state.session.record_execution("execution_completed",json!({"schema":"ox.execution.v1","id":effect_id,"exit_code":result.exit_code,"cancelled":result.cancelled,
            "termination":result.termination,"durationMs":duration_ms})).map_err(|e|e.to_string())?;
    }
    if truncated { text.push_str("\n[Output truncated at 256 KiB]"); }
    let data = json!({"output":text,"exitCode":result.exit_code,"cancelled":result.cancelled,
        "timedOut":result.timed_out,"truncated":truncated,"termination":result.termination,"durationMs":duration_ms});
    state.session.append_message(json!({"role":"bashExecution","command":command,
        "output":text,"exitCode":result.exit_code,"cancelled":result.cancelled,
        "termination":result.termination,"timedOut":result.timed_out,"truncated":truncated,
        "durationMs":duration_ms,"excludeFromContext":excluded,"timestamp":chrono::Utc::now().timestamp_millis()}))
        .map_err(|error| error.to_string())?;
    Ok(data)
}

