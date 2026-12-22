use super::bash;
use crate::Result;
use serde_json::{json, Value};
use std::path::PathBuf;
use tokio::sync::{mpsc, watch};

pub struct Output {
    pub exit_code: Option<i32>,
    pub cancelled: bool,
    pub timed_out: bool,
    pub details: Value,
    pub images: Vec<Value>,
}

#[derive(Default)]
pub struct RuntimeTools {
    pub pty: Option<std::sync::Arc<super::pty::PtyManager>>,
    pub pty_admission: Option<super::pty::Admission>,
    pub mcp: Option<std::sync::Arc<super::mcp::Snapshot>>,
}

pub fn definitions() -> Vec<Value> {
    ox_tool_specs::definitions()
}

pub async fn execute_call(
    name: String,
    arguments: Value,
    cwd: PathBuf,
    output: mpsc::Sender<Vec<u8>>,
    cancel: watch::Receiver<bool>,
) -> Result<Output> {
    execute_owned(name, arguments, cwd, output, cancel, None).await
}

pub async fn execute_owned(
    name: String,
    arguments: Value,
    cwd: PathBuf,
    output: mpsc::Sender<Vec<u8>>,
    cancel: watch::Receiver<bool>,
    session_id: Option<String>,
) -> Result<Output> {
    let snapshot = std::sync::Arc::new(super::extensions::Snapshot::load());
    execute_snapshot(name, arguments, cwd, output, cancel, session_id, snapshot).await
}

pub async fn execute_snapshot(
    name: String,
    arguments: Value,
    cwd: PathBuf,
    output: mpsc::Sender<Vec<u8>>,
    cancel: watch::Receiver<bool>,
    session_id: Option<String>,
    snapshot: std::sync::Arc<super::extensions::Snapshot>,
) -> Result<Output> {
    execute_snapshot_observed(
        name,
        arguments,
        cwd,
        output,
        cancel,
        session_id,
        snapshot,
        None,
        None,
    )
    .await
}

pub async fn execute_snapshot_observed(
    name: String,
    arguments: Value,
    cwd: PathBuf,
    output: mpsc::Sender<Vec<u8>>,
    cancel: watch::Receiver<bool>,
    session_id: Option<String>,
    snapshot: std::sync::Arc<super::extensions::Snapshot>,
    call_id: Option<String>,
    hooks_tx: Option<mpsc::Sender<super::hooks::HookObservation>>,
) -> Result<Output> {
    execute_runtime_observed(name, arguments, cwd, output, cancel, session_id,
        snapshot, call_id, hooks_tx, RuntimeTools::default()).await
}

pub async fn execute_runtime_observed(
    name: String,
    arguments: Value,
    cwd: PathBuf,
    output: mpsc::Sender<Vec<u8>>,
    cancel: watch::Receiver<bool>,
    session_id: Option<String>,
    snapshot: std::sync::Arc<super::extensions::Snapshot>,
    call_id: Option<String>,
    hooks_tx: Option<mpsc::Sender<super::hooks::HookObservation>>,
    runtime: RuntimeTools,
) -> Result<Output> {
    let effective_arguments = ox_tool_specs::normalize_arguments(&name, &arguments);
    if super::sandbox::Policy::from_env()? != super::sandbox::Policy::Off {
        if !snapshot.hooks.is_empty() || name.starts_with("ext_") || name.starts_with("mcp_") {
            return Err("process extensions/hooks are not admitted in restricted execution".into());
        }
        if matches!(name.as_str(), "read" | "write" | "edit" | "ls" | "find" | "grep") {
            return super::worker::execute(name, effective_arguments, cwd, output, cancel).await;
        }
    }
    super::hooks::run_observed(
        &snapshot.hooks,
        "before_tool",
        &json!({"event":"before_tool","tool":name,"arguments":arguments,"result":Value::Null}),
        cwd.clone(),
        cancel.clone(),
        session_id.clone(),
        call_id.clone(),
        hooks_tx.clone(),
        std::time::Duration::from_secs(5),
    )
    .await;
    let result = execute_inner(
        name.clone(),
        effective_arguments,
        cwd.clone(),
        output,
        cancel.clone(),
        session_id.clone(),
        &snapshot,
        runtime,
    )
    .await;
    let status = match &result {
        Ok(value) => json!({
            "exitCode": value.exit_code,
            "cancelled": value.cancelled,
            "timedOut": value.timed_out
        }),
        Err(error) => json!({"error": error.to_string()}),
    };
    if !*cancel.borrow()
        && !result.as_ref().err().is_some_and(|error| error.downcast_ref::<super::worker::Uncertain>().is_some()
            || error.downcast_ref::<super::mcp::Uncertain>().is_some())
    {
        super::hooks::run_observed(
            &snapshot.hooks,
            "after_tool",
            &json!({"event":"after_tool","tool":name,"arguments":arguments,"result":status}),
            cwd,
            cancel,
            session_id,
            call_id,
            hooks_tx,
            std::time::Duration::from_secs(5),
        )
        .await;
    }
    result
}

async fn execute_inner(
    name: String,
    arguments: Value,
    cwd: PathBuf,
    output: mpsc::Sender<Vec<u8>>,
    cancel: watch::Receiver<bool>,
    session_id: Option<String>,
    snapshot: &super::extensions::Snapshot,
    runtime: RuntimeTools,
) -> Result<Output> {
    if super::pty::is_tool(&name) {
        let owner = runtime.pty.ok_or("no persistent PTY owner for this session")?;
        let admission = runtime.pty_admission.ok_or("persistent PTY operation requires execution admission")?;
        let details = owner.execute(&name, arguments, cwd, admission, cancel).await?;
        output.send(serde_json::to_vec(&details)?).await.map_err(|_| {
            super::worker::Uncertain("PTY operation completed but its output consumer closed; inspect the owned handle before retrying".into())
        })?;
        let cancelled = details.get("cancelled").and_then(Value::as_bool).unwrap_or(false);
        let timed_out = details.get("timed_out").or_else(|| details.get("timedOut")).and_then(Value::as_bool).unwrap_or(false);
        let exit_code = if details["status"] == "ended" {
            details["termination"]["exit_code"].as_i64().and_then(|code| i32::try_from(code).ok())
                .or_else(|| (!cancelled && !timed_out && details["error"].is_null()).then_some(0))
        } else { Some(0) };
        return Ok(Output { exit_code, cancelled, timed_out, details, images: vec![] });
    }
    if name.starts_with("mcp_") {
        let snapshot = runtime.mcp.ok_or("no MCP catalog admitted for this session")?;
        if !snapshot.contains(&name) { return Err("MCP tool is not in the admitted catalog".into()); }
        return snapshot.execute(&name, arguments, output, cancel).await;
    }
    if matches!(
        name.as_str(),
        "read" | "write" | "edit" | "ls" | "find" | "grep"
    ) {
        let outstanding=crate::agent::blocking::track();
        let (text, details, images) = tokio::task::spawn_blocking(move || -> Result<_> {
            let _outstanding=outstanding;
            if name == "read" {
                if let Some(image) = super::image::read(&arguments, &cwd, &cancel)? {
                    return Ok(("Read image".to_string(), Value::Null, vec![image]));
                }
            }
            let (text, details) = if name == "ls" {
                super::ls::execute(&arguments, &cwd, &cancel)
            } else if name == "find" {
                super::find::execute(&arguments, &cwd, &cancel)
            } else if name == "grep" {
                super::grep::execute(&arguments, &cwd, &cancel)
            } else {
                super::files::execute(&name, &arguments, &cwd, &cancel)
            }?;
            Ok((text, details, Vec::new()))
        })
        .await??;
        let _ = output.send(text.into_bytes()).await;
        return Ok(Output {
            exit_code: Some(0),
            cancelled: false,
            timed_out: false,
            details,
            images,
        });
    }
    if name != "bash" {
        if name.starts_with("ext_") {
            let tool = snapshot.tools.iter().find(|tool| tool.name == name)
                .ok_or_else(|| format!("unknown process tool: {name}"))?;
            let command = super::extensions::command(&tool, &arguments)?;
            let result = bash::run_owned(command, cwd, output, cancel,
                std::time::Duration::from_secs(120), session_id).await?;
            return Ok(Output { exit_code:result.exit_code, cancelled:result.cancelled,
                timed_out:result.timed_out, details:json!({"processTool":name,"termination":result.termination}), images:vec![] });
        }
        return Err(format!("unknown tool: {name}").into());
    }
    let command = arguments["command"]
        .as_str()
        .ok_or("bash command must be a string")?
        .to_owned();
    let seconds = match arguments.get("timeout") {
        None => 120.0,
        Some(value) => value
            .as_f64()
            .filter(|n| n.is_finite() && *n > 0.0 && *n <= 86400.0)
            .ok_or("bash timeout must be between 0 and 86400 seconds")?,
    };
    let result = bash::run_owned(
        command,
        cwd,
        output,
        cancel,
        std::time::Duration::from_secs_f64(seconds),
        session_id,
    )
    .await?;
    Ok(Output {
        exit_code: result.exit_code,
        cancelled: result.cancelled,
        timed_out: result.timed_out,
        details: result.termination.map(|receipt| json!({"termination":receipt})).unwrap_or(Value::Null),
        images: Vec::new(),
    })
}

pub async fn execute(
    command: String,
    cwd: PathBuf,
    output: mpsc::Sender<Vec<u8>>,
    cancel: watch::Receiver<bool>,
) -> Result<bash::Output> {
    bash::run(command, cwd, output, cancel).await
}

