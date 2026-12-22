use serde_json::Value;
use std::path::PathBuf;
use tokio::sync::{mpsc, watch};

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum HookObservation {
    Start {
        hook_run_id: String,
        parent_tool_call_id: String,
        hook_name: String,
        phase: String,
    },
    End {
        hook_run_id: String,
        parent_tool_call_id: String,
        hook_name: String,
        phase: String,
        status: String,
        exit_code: Option<i32>,
        duration_ms: u64,
        error: Option<String>,
    },
}

pub async fn run_observed(
    hooks: &[super::extensions::Tool],
    event: &str,
    payload: &Value,
    cwd: PathBuf,
    cancel: watch::Receiver<bool>,
    session_id: Option<String>,
    parent_tool_call_id: Option<String>,
    observer: Option<mpsc::Sender<HookObservation>>,
    limit: std::time::Duration,
) -> Vec<(String, String)> {
    let mut answers = Vec::new();
    let exact = format!("ext_{event}");
    let prefix = format!("ext_{event}_");
    for hook in hooks {
        if hook.name != exact && !hook.name.starts_with(&prefix) {
            continue;
        }
        let hook_run_id = uuid::Uuid::new_v4().to_string();
        let call_id = parent_tool_call_id.clone().unwrap_or_default();
        let started = std::time::Instant::now();
        if let Some(obs) = &observer {
            let _ = obs
                .send(HookObservation::Start {
                    hook_run_id: hook_run_id.clone(),
                    parent_tool_call_id: call_id.clone(),
                    hook_name: hook.name.clone(),
                    phase: event.to_string(),
                })
                .await;
        }
        let (status, exit_code, error, stdout) = match super::extensions::command(hook, payload) {
            Err(err) => ("error", None, Some(err), None),
            Ok(command) => {
                let (output, mut receiver) = mpsc::channel(16);
                let (errors, mut error_receiver) = mpsc::channel(16);
                let execution = super::bash::run_piped(
                    command,
                    cwd.clone(),
                    Some(payload.to_string().into_bytes()),
                    output,
                    errors,
                    cancel.clone(),
                    limit,
                    session_id.clone(),
                );
                let collect = async {
                    let mut bytes = Vec::new();
                    while let Some(chunk) = receiver.recv().await {
                        bytes.extend_from_slice(&chunk);
                    }
                    bytes
                };
                let drain = async {
                    while error_receiver.recv().await.is_some() {}
                };
                let (outcome, stdout, ()) = tokio::join!(execution, collect, drain);
                match outcome {
                    Err(err) => (
                        if err.downcast_ref::<super::worker::Uncertain>().is_some() { "uncertain" } else { "error" },
                        None,
                        Some(err.to_string()),
                        None,
                    ),
                    Ok(outcome) if outcome.cancelled => {
                        ("cancelled", outcome.exit_code, Some(format!("{event} hook cancelled")), None)
                    }
                    Ok(outcome) if outcome.timed_out => {
                        ("timed_out", outcome.exit_code, Some(format!("{event} hook timed out")), None)
                    }
                    Ok(outcome) if outcome.exit_code != Some(0) => (
                        "failed",
                        outcome.exit_code,
                        Some(format!("{event} hook failed: {:?}", outcome.exit_code)),
                        None,
                    ),
                    Ok(_) => ("completed", Some(0), None, Some(stdout)),
                }
            }
        };
        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if let Some(obs) = &observer {
            let _ = obs
                .send(HookObservation::End {
                    hook_run_id,
                    parent_tool_call_id: call_id,
                    hook_name: hook.name.clone(),
                    phase: event.to_string(),
                    status: status.to_string(),
                    exit_code,
                    duration_ms,
                    error,
                })
                .await;
        }
        if let Some(stdout) = stdout {
            answers.push((hook.name.clone(), String::from_utf8_lossy(&stdout).into_owned()));
        }
    }
    answers
}
