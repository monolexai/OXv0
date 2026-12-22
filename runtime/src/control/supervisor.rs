use super::{client, process, storage};
use crate::Result;
use serde_json::{json, Value};
use std::{path::{Path, PathBuf}, time::Duration};
use tokio::{io::AsyncWriteExt, net::{UnixListener, UnixStream}, task::JoinSet};

pub fn sockets() -> Result<PathBuf> {
    let home = ox_protocol::paths::home_directory().ok_or("HOME or USERPROFILE required")?;
    Ok(ox_protocol::paths::configured_runtime_sockets(&home))
}

pub async fn inventory_at(directory: &Path) -> Result<Value> {
    use std::os::unix::fs::FileTypeExt;
    let entries = match std::fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(json!({"roots":[],"truncated":false})),
        Err(error) => return Err(error.into()),
    };
    let mut paths = Vec::new();
    for entry in entries {
        let Ok(entry) = entry else { continue; };
        if entry.path().extension().is_some_and(|extension| extension == "sock")
            && entry.file_type().is_ok_and(|kind| kind.is_socket()) {
            paths.push(entry.path());
        }
    }
    paths.sort();
    let mut rows = Vec::new();
    let mut tasks = JoinSet::new();
    let mut pending = paths.into_iter();
    loop {
        while tasks.len() < 16 {
            let Some(path) = pending.next() else { break; };
            tasks.spawn(async move {
                match client::probe(&path).await {
                    Ok(root) => json!({"socket":path,"status":"live","root":root}),
                    Err(error) => json!({"socket":path,"status":"unverified","error":error.to_string()}),
                }
            });
        }
        match tasks.join_next().await {
            Some(Ok(row)) => rows.push(row),
            Some(Err(error)) => rows.push(json!({"status":"unverified","error":error.to_string()})),
            None => break,
        }
    }
    rows.sort_by_key(|row|row["socket"].as_str().unwrap_or("").to_owned());
    Ok(json!({"schema":"ox.runtime.inventory.v1","observedAtMs":chrono::Utc::now().timestamp_millis(),
        "roots":rows,"truncated":false,"rootLimit":128,
        "rootProcessesOwned":false,"journalWritersOwned":false,"rawCommandsReplayed":0}))
}

fn preserve_stale(previous: &Value, current: &mut Value) {
    let Some(rows) = current["roots"].as_array_mut() else { return; };
    for old in previous["roots"].as_array().into_iter().flatten() {
        if !rows.iter().any(|row|row["socket"] == old["socket"]) {
            let mut stale = old.clone();
            stale["status"] = json!("stale");
            rows.push(stale);
        }
    }
}

struct Endpoint {
    path: PathBuf,
    device: u64,
    inode: u64,
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        use std::os::unix::fs::MetadataExt;
        if std::fs::symlink_metadata(&self.path).is_ok_and(|metadata|
            metadata.dev() == self.device && metadata.ino() == self.inode) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

async fn bind(path: &Path) -> Result<(UnixListener, Endpoint)> {
    use std::os::unix::fs::{MetadataExt,PermissionsExt};
    if std::fs::symlink_metadata(path).is_ok() {
        match tokio::time::timeout(Duration::from_secs(1),UnixStream::connect(path)).await {
            Ok(Err(error)) if matches!(error.kind(),std::io::ErrorKind::ConnectionRefused | std::io::ErrorKind::NotFound) => {
                std::fs::remove_file(path)?;
            }
            _ => return Err("supervisor endpoint liveness is not known dead".into()),
        }
    }
    let listener = UnixListener::bind(path)?;
    std::fs::set_permissions(path,std::fs::Permissions::from_mode(0o600))?;
    let metadata = std::fs::symlink_metadata(path)?;
    Ok((listener,Endpoint {path:path.to_owned(),device:metadata.dev(),inode:metadata.ino()}))
}

pub async fn run(store: &Path, once: bool) -> Result<Value> {
    storage::directory(store)?;
    let _election = storage::lock(&store.join("supervisor.lock"))?;
    let nonce = uuid::Uuid::new_v4().to_string();
    let owner = process::sample(std::process::id())?.ok_or("supervisor process identity missing")?;
    let directory = sockets()?;
    let mut snapshot = inventory_at(&directory).await?;
    let metadata = json!({"schema":"ox.runtime.supervisor.v1","nonce":nonce,
        "process":owner,"runtimeIdentity":crate::agent::identity::runtime(),
        "scope":"metadata_only","ownsAgentState":false,"ownsProviderTokens":false,
        "ownsJournalWriter":false,"ownsToolPty":false});
    if once {
        return Ok(json!({"supervisor":metadata,"inventory":snapshot,"running":false}));
    }
    let socket = store.join("supervisor.sock");
    let (listener,_endpoint) = bind(&socket).await?;
    let snapshot_path = store.join("directory.json");
    storage::atomic_json(&snapshot_path,&json!({"supervisor":metadata,"inventory":snapshot}))?;
    println!("{}",json!({"type":"supervisor_listening","socket":socket,"supervisor":metadata}));
    let mut refreshing = JoinSet::new();
    let mut clients = JoinSet::new();
    let mut interval = tokio::time::interval(Duration::from_secs(1));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = interval.tick(), if refreshing.is_empty() => {
                let directory = directory.clone();
                refreshing.spawn(async move { inventory_at(&directory).await });
            }
            Some(result) = refreshing.join_next(), if !refreshing.is_empty() => {
                if let Ok(Ok(mut current)) = result {
                    preserve_stale(&snapshot,&mut current);
                    snapshot = current;
                    let _ = storage::atomic_json(&snapshot_path,&json!({"supervisor":metadata,"inventory":snapshot}));
                }
            }
            Some(_) = clients.join_next(), if !clients.is_empty() => {}
            accepted = listener.accept() => {
                let Ok((mut stream,_)) = accepted else { continue; };
                if !stream.peer_cred().is_ok_and(|credential| credential.uid() == unsafe { libc::geteuid() }) { continue; }
                let metadata = metadata.clone();
                let snapshot = snapshot.clone();
                clients.spawn(async move {
                    let response = async {
                        client::write(&mut stream,&json!({"type":"supervisor_hello","supervisor":metadata})).await?;
                        let request = client::read(&mut stream).await?;
                        let data = match request["type"].as_str() {
                            Some("probe") => json!({"supervisor":metadata}),
                            Some("inventory") => json!({"supervisor":metadata,"inventory":snapshot}),
                            _ => return Err("supervisor only serves metadata".into()),
                        };
                        client::write(&mut stream,&data).await?;
                        stream.shutdown().await?;
                        Ok::<(),Box<dyn std::error::Error+Send+Sync>>(())
                    };
                    let _ = tokio::time::timeout(Duration::from_secs(5),response).await;
                });
            }
        }
    }
    refreshing.abort_all();
    clients.abort_all();
    Ok(json!({"supervisor":metadata,"phase":"stopped","rootProcessesChanged":false}))
}

pub async fn status(store: &Path) -> Result<Value> {
    let path = store.join("supervisor.sock");
    tokio::time::timeout(Duration::from_secs(5),async {
        let mut stream = UnixStream::connect(path).await?;
        if stream.peer_cred()?.uid() != unsafe { libc::geteuid() } { return Err("supervisor peer changed".into()); }
        let hello = client::read(&mut stream).await?;
        client::write(&mut stream,&json!({"type":"inventory","nonce":hello["supervisor"]["nonce"]})).await?;
        client::read(&mut stream).await
    }).await?
}
