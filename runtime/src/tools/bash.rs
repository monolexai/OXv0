use crate::Result;
use std::path::PathBuf;
use std::process::Stdio;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[cfg(windows)]
use tokio::process::Command;
use tokio::sync::{mpsc, watch};
pub use super::process_group::TerminationReceipt;

#[derive(Debug)]
pub struct Output {
    pub exit_code: Option<i32>,
    pub cancelled: bool,
    pub timed_out: bool,
    pub termination: Option<TerminationReceipt>,
}

pub async fn run(
    command: String,
    cwd: PathBuf,
    output: mpsc::Sender<Vec<u8>>,
    cancel: watch::Receiver<bool>,
) -> Result<Output> {
    run_with_timeout(
        command,
        cwd,
        output,
        cancel,
        std::time::Duration::from_secs(120),
    )
    .await
}

pub async fn run_with_timeout(
    command: String,
    cwd: PathBuf,
    output: mpsc::Sender<Vec<u8>>,
    cancel: watch::Receiver<bool>,
    limit: std::time::Duration,
) -> Result<Output> {
    run_owned(command, cwd, output, cancel, limit, None).await
}

pub async fn run_owned(
    command: String,
    cwd: PathBuf,
    output: mpsc::Sender<Vec<u8>>,
    cancel: watch::Receiver<bool>,
    limit: std::time::Duration,
    session_id: Option<String>,
) -> Result<Output> {
    run_piped(command, cwd, None, output.clone(), output, cancel, limit, session_id).await
}

pub async fn run_piped(
    command: String,
    cwd: PathBuf,
    input: Option<Vec<u8>>,
    output: mpsc::Sender<Vec<u8>>,
    errors: mpsc::Sender<Vec<u8>>,
    mut cancel: watch::Receiver<bool>,
    limit: std::time::Duration,
    session_id: Option<String>,
) -> Result<Output> {
    if *cancel.borrow() {
        return Ok(Output {
            exit_code: None,
            cancelled: true,
            timed_out: false,
            termination: None,
        });
    }
    #[cfg(not(windows))]
    let mut process = if super::sandbox::Policy::from_env()?==super::sandbox::Policy::Off {tokio::process::Command::new("bash")}
        else {super::sandbox::command(std::path::Path::new("/bin/bash"), &cwd, super::sandbox::Policy::from_env()?)?};
    #[cfg(windows)]
    let mut process = Command::new(super::windows_shell::program()?);
    #[cfg(windows)]
    if super::sandbox::Policy::from_env()? != super::sandbox::Policy::Off { return Err("required OX sandbox unavailable on Windows".into()); }
    process.arg("-c").arg(command).stdin(if input.is_some() { Stdio::piped() } else { Stdio::null() });
    if let Some(id) = session_id {
        process.env("OX_SESSION_ID", id);
        process.env_remove("NIIA_SESSION_ID");
    } else {
        process.env_remove("OX_SESSION_ID");
    }
    process
        .current_dir(cwd)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let mut child = super::process_group::ToolProcess::spawn(&mut process)?;
    let stdout = child.take_stdout().ok_or("missing bash stdout")?;
    let stderr = child.take_stderr().ok_or("missing bash stderr")?;
    let stdin = child.take_stdin();
    let feed = async {
        if let (Some(mut stdin), Some(input)) = (stdin, input) {
            let _ = stdin.write_all(&input).await;
        }
        Ok::<_, std::io::Error>(())
    };
    let drain = async {
        tokio::try_join!(feed, pump(stdout, output), pump(stderr, errors))?;
        Ok::<_, std::io::Error>(())
    };
    enum End {
        Exit(std::io::Result<std::process::ExitStatus>),
        Cancel,
        Timeout,
    }
    let end = {
        let completion = async {
            drain.await?;
            child.wait().await
        };
        tokio::select! {
            biased;
            _ = cancel.changed() => End::Cancel,
            _ = tokio::time::sleep(limit) => End::Timeout,
            status = completion => End::Exit(status),
        }
    };
    match end {
        End::Exit(Ok(status)) => Ok(Output {
            exit_code: status.code(),
            cancelled: false,
            timed_out: false,
            termination: None,
        }),
        End::Exit(Err(error)) => {
            let termination = child.terminate().await;
            if termination.custody_uncertain {
                return Err(Box::new(super::worker::Uncertain(format!("{error}; {termination}"))));
            }
            Err(format!("{error}; {termination}").into())
        }
        End::Cancel | End::Timeout => {
            let termination = child.terminate().await;
            if termination.custody_uncertain {
                return Err(Box::new(super::worker::Uncertain(format!(
                    "bash {}; {termination}", if matches!(end, End::Cancel) { "cancelled" } else { "timed out" }
                ))));
            }
            Ok(Output {
                exit_code: termination.exit_code,
                cancelled: matches!(end, End::Cancel),
                timed_out: matches!(end, End::Timeout),
                termination: Some(termination),
            })
        }
    }
}

async fn pump(
    mut reader: impl tokio::io::AsyncRead + Unpin,
    tx: mpsc::Sender<Vec<u8>>,
) -> std::io::Result<()> {
    let mut buffer = [0u8; 4096];
    let mut pending = Vec::new();
    loop {
        let count = reader.read(&mut buffer).await?;
        if count == 0 {
            if !pending.is_empty() {
                let _ = tx.send(pending).await;
            }
            return Ok(());
        }
        pending.extend_from_slice(&buffer[..count]);
        let end = complete_prefix(&pending);
        if end == 0 {
            continue;
        }
        let bytes = pending.drain(..end).collect();
        let _ = tx.send(bytes).await;
    }
}

fn complete_prefix(bytes: &[u8]) -> usize {
    let mut offset = 0;
    while offset < bytes.len() {
        match std::str::from_utf8(&bytes[offset..]) {
            Ok(_) => return bytes.len(),
            Err(error) => {
                offset += error.valid_up_to();
                match error.error_len() {
                    Some(length) => offset += length,
                    None => return offset,
                }
            }
        }
    }
    offset
}

