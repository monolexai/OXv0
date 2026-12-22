use crate::{
    agent::types::{EngineCommand, EngineEvent},
    Result,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    sync::mpsc,
    time::{timeout, Duration},
};

pub async fn serve(
    input: impl AsyncRead + Unpin + Send + 'static,
    output: impl AsyncWrite + Unpin + Send + 'static,
    commands: mpsc::Sender<EngineCommand>,
    events: mpsc::Receiver<EngineEvent>,
    session_id: String,
    cwd: String,
) -> Result<()> {
    serve_with_history(input, output, commands, events, session_id, cwd,
        ox_protocol::ui::History::Pushed).await
}

pub async fn serve_with_history(
    input: impl AsyncRead + Unpin + Send + 'static,
    output: impl AsyncWrite + Unpin + Send + 'static,
    commands: mpsc::Sender<EngineCommand>,
    mut events: mpsc::Receiver<EngineEvent>,
    session_id: String,
    cwd: String,
    history: ox_protocol::ui::History,
) -> Result<()> {
    let (wire, packets) = mpsc::channel(128);
    wire.send(super::wire::encode(&hello(session_id, cwd, history)?)?)
        .await
        .map_err(|_| "RPC output closed")?;
    let mut reader = tokio::spawn(super::input::run(input, commands.clone(), wire.clone(), true));
    let event_wire = wire.clone();
    let mut forwarder = tokio::spawn(async move {
        let mut canonical=false;
        while let Some(event) = events.recv().await {
            if matches!(event,EngineEvent::CanonicalReplayEnd) {
                event_wire.send(b"{\"type\":\"canonical_replay_end\"}\n".to_vec()).await.map_err(|_|"RPC output closed")?;
                continue;
            }
            if let EngineEvent::Barrier(crossed) = event {
                let _ = crossed.send(());
                continue;
            }
            if let EngineEvent::Canonical(bytes)=event {
                canonical=true;
                event_wire.send(bytes).await.map_err(|_| "RPC output closed")?;
                continue;
            }
            if canonical {continue;}
            for packet in super::delta::packets(event) {
                event_wire
                    .send(super::wire::encode(&packet)?)
                    .await
                    .map_err(|_| "RPC output closed")?;
            }
        }
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
    });
    drop(wire);
    let mut writer = tokio::spawn(write_packets(output, packets));
    let (finished, result) = tokio::select! {
        result = &mut reader => (0, joined(result)),
        result = &mut writer => (1, joined(result)),
        result = &mut forwarder => (2, joined(result)),
    };
    let _ = commands.send(EngineCommand::Shutdown).await;
    let drain = if finished == 0 {
        timeout(Duration::from_secs(2), async {
            joined((&mut forwarder).await)?;
            joined((&mut writer).await)
        })
        .await
        .map_err(|_| "RPC output remained blocked at shutdown".into())
        .and_then(|result| result)
    } else if finished == 2 {
        reader.abort();
        let _ = (&mut reader).await;
        timeout(Duration::from_secs(2), &mut writer)
            .await
            .map_err(|_| "RPC output remained blocked at shutdown".into())
            .and_then(joined)
    } else {
        Ok(())
    };
    reader.abort();
    forwarder.abort();
    writer.abort();
    result.and(drain)
}

fn hello(session_id: String, cwd: String, history: ox_protocol::ui::History) -> Result<serde_json::Value> {
    let journal_history = matches!(&history, ox_protocol::ui::History::JournalFile { .. });
    let mut profile = ox_protocol::ui::HostProfile::full(
        super::identity(),
        ox_protocol::ui::SessionInfo {
            id: session_id,
            cwd,
            attached: false,
        },
        history,
    );
    profile.capabilities.extend(super::runtime_capabilities());
    if journal_history {
        profile.capabilities.insert(ox_protocol::ui::Capability::BootstrapSnapshot);
    }
    let mut hello = profile.to_hello()?;
    hello["runtimeIdentity"] = serde_json::json!(crate::agent::identity::runtime());
    hello["sessionGeneration"] = serde_json::json!(0);
    hello["rootControl"] = serde_json::json!({"mode":"stdio","drain":false,
        "observerSubscriptions":0,"controllerHandoff":0});
    Ok(hello)
}

pub async fn pump(
    input: impl AsyncRead + Unpin + Send + 'static,
    output: impl AsyncWrite + Unpin + Send + 'static,
    commands: mpsc::Sender<EngineCommand>,
    wire: mpsc::Sender<Vec<u8>>,
    packets: mpsc::Receiver<Vec<u8>>,
    halt_on_eof: bool,
) -> Result<()> {
    let mut reader = tokio::spawn(super::input::run(input, commands.clone(), wire, halt_on_eof));
    let mut writer = tokio::spawn(write_packets(output, packets));
    let (finished, result) = tokio::select! {
        result = &mut reader => (0, joined(result)),
        result = &mut writer => (1, joined(result)),
    };
    if halt_on_eof {
        let _ = commands.send(EngineCommand::Shutdown).await;
        if finished == 0 {
            timeout(Duration::from_secs(2), &mut writer)
                .await
                .map_err(|_| "RPC output remained blocked at shutdown".into())
                .and_then(joined)?;
        }
        reader.abort();
        writer.abort();
        result
    } else {
        reader.abort();
        writer.abort();
        Ok(())
    }
}

pub(crate) async fn socket_pump(
    input: impl AsyncRead + Unpin,
    output: impl AsyncWrite + Unpin,
    commands: mpsc::Sender<EngineCommand>,
    wire: super::delivery::Sender,
    packets: mpsc::UnboundedReceiver<super::delivery::Packet>,
    lease: super::control::Lease,
) -> Result<()> {
    let reading = super::input::run_controlled(input, commands, wire.clone(), lease);
    let writing = super::delivery::write(output, packets, wire.clone(), None);
    tokio::pin!(reading, writing);
    tokio::select! {
        result = &mut reading => {
            wire.close(if result.is_ok() { "connection_eof" } else { "rpc_input_failed" }, None);
            result
        }
        result = &mut writing => result,
    }
}

fn joined(result: std::result::Result<Result<()>, tokio::task::JoinError>) -> Result<()> {
    result?
}

async fn write_packets(
    mut output: impl AsyncWrite + Unpin,
    mut packets: mpsc::Receiver<Vec<u8>>,
) -> Result<()> {
    while let Some(packet) = packets.recv().await {
        output.write_all(&packet).await?;
        output.flush().await?;
    }
    Ok(())
}

