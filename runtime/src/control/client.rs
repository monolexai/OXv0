use super::{manifest::Compatibility, process};
use crate::{agent::identity::Expected, Result};
use ox_protocol::ui::{History, HostProfile};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{path::{Path, PathBuf}, time::Duration};
use tokio::{io::{AsyncRead, AsyncReadExt, AsyncWriteExt}, net::UnixStream};

pub const IO_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Root {
    pub socket: PathBuf,
    pub target: Expected,
    pub session_file: PathBuf,
    pub cwd: PathBuf,
    pub process: process::Sample,
    pub executable: PathBuf,
    pub build: Value,
    pub protocol: u32,
    pub compatibility: Option<Compatibility>,
    pub attached: bool,
    pub lifecycle: Value,
    pub drain_supported: bool,
}

pub async fn read(reader: &mut (impl AsyncRead + Unpin)) -> Result<Value> {
    let mut bytes = Vec::new();
    loop {
        let byte = reader.read_u8().await?;
        if byte == b'\n' { return Ok(serde_json::from_slice(&bytes)?); }
        if bytes.len() >= 1024 * 1024 { return Err("control frame exceeds 1 MiB".into()); }
        bytes.push(byte);
    }
}

pub async fn write(stream: &mut UnixStream, value: &Value) -> Result<()> {
    let mut bytes = serde_json::to_vec(value)?;
    if bytes.len() >= 1024 * 1024 { return Err("control request exceeds frame bound".into()); }
    bytes.push(b'\n');
    tokio::time::timeout(IO_TIMEOUT, stream.write_all(&bytes)).await??;
    Ok(())
}

pub async fn connect(path: &Path) -> Result<(UnixStream, Root)> {
    use std::os::unix::fs::MetadataExt;
    if !path.is_absolute() { return Err("root socket must be an absolute path".into()); }
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.uid() != unsafe { libc::geteuid() } {
        return Err("root socket ownership or mode is unsafe".into());
    }
    let mut stream = tokio::time::timeout(IO_TIMEOUT, UnixStream::connect(path)).await??;
    if stream.peer_cred()?.uid() != metadata.uid() { return Err("socket peer owner changed".into()); }
    let hello = tokio::time::timeout(IO_TIMEOUT, read(&mut stream)).await??;
    let profile = HostProfile::parse(&hello).map_err(|error| format!("root hello: {error}"))?;
    if profile.host.name != "ox-runtime" || profile.host.generation != "v0" {
        return Err("control requires the native OXv0 owner".into());
    }
    let identity = &hello["runtimeIdentity"];
    let pid = u32::try_from(identity["pid"].as_u64().ok_or("runtime PID missing")?)?;
    let process = process::sample(pid)?.filter(|process| process.running).ok_or("root process is not live")?;
    #[cfg(target_os = "linux")]
    if stream.peer_cred()?.pid().is_some_and(|peer| peer != pid as i32) {
        return Err("runtime PID differs from socket peer".into());
    }
    let instance_id = identity["instanceId"].as_str().ok_or("runtime instance missing")?.to_owned();
    let session_file = match profile.history {
        History::JournalFile { path } => PathBuf::from(path),
        _ => return Err("root has no canonical journal path".into()),
    };
    let cwd = PathBuf::from(&profile.session.cwd);
    let executable = PathBuf::from(identity["executable"].as_str().ok_or("runtime executable missing")?);
    let compatibility = hello["rootControl"].get("compatibility").cloned()
        .map(serde_json::from_value).transpose()?;
    let target = Expected { instance_id, session_id:profile.session.id,
        session_generation:hello["sessionGeneration"].as_u64().ok_or("session generation missing")? };
    Ok((stream, Root { socket:path.to_owned(), target, session_file, cwd, process, executable,
        build:identity["build"].clone(), protocol:profile.protocol, compatibility,
        attached:profile.session.attached, lifecycle:hello["lifecycle"].clone(),
        drain_supported:hello["rootControl"]["drain"] == true }))
}

pub async fn probe(path: &Path) -> Result<Root> {
    let (mut stream, root) = connect(path).await?;
    write(&mut stream, &json!({"type":"probe"})).await?;
    Ok(root)
}

pub async fn snapshot(path: &Path, expected: &Expected) -> Result<Value> {
    let (mut stream, root) = connect(path).await?;
    if &root.target != expected { return Err("root identity changed before snapshot".into()); }
    write(&mut stream, &json!({"type":"observe"})).await?;
    let request_id = uuid::Uuid::new_v4().to_string();
    write(&mut stream, &json!({"id":request_id,"type":"get_state"})).await?;
    tokio::time::timeout(IO_TIMEOUT, async {
        loop {
            let value = read(&mut stream).await?;
            if value["type"] == "response" && value["id"] == request_id {
                if value["success"] != true { return Err("root snapshot rejected".into()); }
                if value["data"]["sessionId"] != expected.session_id
                    || value["data"]["sessionGeneration"] != expected.session_generation
                    || value["data"]["runtimeIdentity"]["instanceId"] != expected.instance_id {
                    return Err("root changed while reading replacement state".into());
                }
                return Ok(value["data"].clone());
            }
        }
    }).await?
}
