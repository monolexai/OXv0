use crate::{agent::types::EngineCommand, Result};
use serde_json::Value;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, BufReader},
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{timeout, Duration},
};

pub async fn run(
    input: impl AsyncRead + Unpin,
    commands: mpsc::Sender<EngineCommand>,
    output: mpsc::Sender<Vec<u8>>,
    halt_on_eof: bool,
) -> Result<()> {
    run_inner(input, commands, output.into(), halt_on_eof, None).await
}

pub(super) async fn run_controlled(
    input: impl AsyncRead + Unpin,
    commands: mpsc::Sender<EngineCommand>,
    output: super::delivery::Sender,
    lease: super::control::Lease,
) -> Result<()> {
    run_inner(input, commands, output.into(), false, Some(lease)).await
}

async fn run_inner(
    input: impl AsyncRead + Unpin,
    commands: mpsc::Sender<EngineCommand>,
    output: super::delivery::Output,
    halt_on_eof: bool,
    lease: Option<super::control::Lease>,
) -> Result<()> {
    let mut input = BufReader::new(input);
    let mut line = vec![];
    let mut responses = JoinSet::new();
    let result: Result<()> = async {
        while read_line(&mut input, &mut line).await? {
            while responses.try_join_next().is_some() {}
            let parsed = serde_json::from_slice::<Value>(&line);
            line.clear();
            let Ok(value) = parsed else { continue };
            if let Some(lease) = &lease {
                let kind = value["type"].as_str().unwrap_or("");
                let stale = !lease.current() || value.get("controllerEpoch")
                    .is_some_and(|epoch| epoch.as_u64() != Some(lease.fence.epoch));
                #[cfg(unix)]
                if kind == "controller_delegate_models" {
                    let result = async {
                        if stale {return Err("stale_controller_epoch".into());}
                        let (reply, answer)=oneshot::channel();
                        lease.admit(&commands, EngineCommand::Inspect {query:crate::agent::types::Query::ModelControl,reply}).await?;
                        let expected=answer.await?;
                        if value["sessionId"]!=expected["sessionId"] || value["sessionGeneration"]!=expected["sessionGeneration"] {
                            return Err("delegation_session_changed".into());
                        }
                        lease.delegate_models(expected)
                    }.await;
                    let response=match result {Ok(data)=>serde_json::json!({"type":"response","id":value["id"],"command":kind,"success":true,"data":data}),
                        Err(error)=>serde_json::json!({"type":"response","id":value["id"],"command":kind,"success":false,"error":error.to_string()})};
                    output.send(super::wire::encode(&response)?).await?;
                    continue;
                }
                if stale || matches!(kind, "controller_state" | "controller_handoff" | "controller_view") {
                    let result = if stale { Err("stale_controller_epoch".into()) }
                        else if kind == "controller_state" { Ok(lease.state()) }
                        else if kind == "controller_view" { Ok(lease.view(value["shown"].as_bool())) }
                        else {
                            match (value["targetConnectionId"].as_str(), value["controllerEpoch"].as_u64()) {
                                (Some(target), Some(epoch)) => lease.offer(target, epoch),
                                _ => Err("targetConnectionId and controllerEpoch required".into()),
                            }
                        };
                    let response = match result {
                        Ok(data) => serde_json::json!({"type":"response","id":value["id"],"command":kind,"success":true,"data":data}),
                        Err(error) => serde_json::json!({"type":"response","id":value["id"],"command":kind,"success":false,"error":error.to_string()}),
                    };
                    output.send(super::wire::encode(&response)?).await?;
                    continue;
                }
            }
            let commands = commands.clone();
            let output = output.clone();
            let lease = lease.clone();
            let (sent, admitted) = oneshot::channel();
            responses.spawn(async move {
                let response = match lease {
                    Some(lease) => super::commands::dispatch_controlled(value, commands, sent, lease).await,
                    None => super::commands::dispatch(value, commands, sent).await,
                };
                let bytes = super::wire::encode(&response).unwrap_or_else(|error| {
                    super::wire::encode(&serde_json::json!({"type":"response","id":response["id"],
                        "command":response["command"],"success":false,"error":error.to_string()}))
                    .expect("error envelope contains only bounded request fields")
                });
                drop(response);
                let _ = output.send(bytes).await;
            });
            let _ = admitted.await;
        }
        Ok(())
    }
    .await;
    let drained = timeout(Duration::from_secs(2), async {
        while responses.join_next().await.is_some() {}
    })
    .await;
    if halt_on_eof {
        let _ = commands.send(EngineCommand::Shutdown).await;
    }
    result?;
    drained.map_err(|_| "RPC responses remained blocked at EOF".into())
}

async fn read_line(
    input: &mut (impl tokio::io::AsyncBufRead + Unpin),
    line: &mut Vec<u8>,
) -> Result<bool> {
    loop {
        let available = input.fill_buf().await?;
        if available.is_empty() {
            if line.is_empty() {
                return Ok(false);
            }
            return Err("unterminated JSON command".into());
        }
        let end = available.iter().position(|byte| *byte == b'\n');
        let count = end.map_or(available.len(), |index| index + 1);
        line.extend_from_slice(&available[..count]);
        input.consume(count);
        if end.is_some() {
            return Ok(true);
        }
    }
}

