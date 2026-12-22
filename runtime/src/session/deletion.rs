use crate::Result;
use serde_json::{json, Value};
use std::ffi::OsStr;
use std::path::Path;
use std::process::Stdio;
use tokio::process::Command;
use tokio::time::{timeout, Duration};

pub async fn delete(active: &Path, requested: &Path) -> Result<Value> {
    delete_with_trash(active, requested, OsStr::new("trash")).await
}

pub async fn delete_with_trash(active: &Path, requested: &Path, trash: &OsStr) -> Result<Value> {
    let path = requested.canonicalize()?;
    if path == active.canonicalize()? {
        return Err("Cannot delete the currently active session".into());
    }
    let lease = std::fs::OpenOptions::new().read(true).write(true).open(&path)?;
    super::writer_lease::try_lock(&lease)?;
    let spawned = Command::new(trash)
        .arg(&path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn();
    if let Ok(mut child) = spawned {
        let status = match timeout(Duration::from_secs(5), child.wait()).await {
            Ok(result) => result?,
            Err(_) => {
                child.start_kill()?;
                child.wait().await?
            }
        };
        if status.success() && !path.exists() {
            return Ok(json!({"message":"Session moved to trash"}));
        }
        if !path.exists() {
            return Ok(json!({"message":"Session deleted"}));
        }
    }
    std::fs::remove_file(&path)?;
    Ok(json!({"message":"Session deleted"}))
}
