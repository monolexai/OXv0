use super::{manifest::{self, Manifest}, storage};
use crate::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{path::{Path, PathBuf}, time::Duration};

pub fn version_directory(store: &Path, version: &str) -> Result<PathBuf> {
    if !storage::hex(version, 64) { return Err("version must be an exact artifact SHA-256".into()); }
    Ok(store.join("versions").join(version))
}

pub fn retained(store: &Path, version: &str) -> Result<Manifest> {
    let directory = version_directory(store, version)?;
    let manifest: Manifest = storage::read_json(&directory.join("manifest.json"))?;
    Ok(manifest)
}

pub async fn stage(store: &Path, path: &Path) -> Result<Value> {
    let mut manifest: Manifest = storage::read_json(path)?;
    let identity = manifest::verify(&manifest, &manifest.runtime).await?;
    storage::directory(store)?;
    let _lease = storage::lock(&store.join("stage.lock"))?;
    let versions = store.join("versions");
    storage::directory(&versions)?;
    let destination = version_directory(store, &manifest.sha256)?;
    if destination.exists() {
        let existing = retained(store, &manifest.sha256)?;
        return Ok(json!({"phase":"staged","version":manifest.sha256,"runtime":existing.runtime,"reused":true}));
    }
    let staging = versions.join(format!(".stage-{}",uuid::Uuid::new_v4()));
    storage::directory(&staging)?;
    let copied = staging.join("ox-runtime");
    let result = async {
        let mut source = storage::regular(&manifest.runtime, storage::MAX_ARTIFACT)?;
        let mut options = std::fs::OpenOptions::new();
        options.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o700);
        }
        let mut output = options.open(&copied)?;
        std::io::copy(&mut source, &mut output)?;
        output.sync_all()?;
        drop(output);
        manifest::verify(&manifest, &copied).await?;
        manifest.runtime = destination.join("ox-runtime");
        storage::create_json(&staging.join("manifest.json"), &manifest)?;
        storage::create_json(&staging.join("ready.json"), &json!({
            "schema":"ox.runtime.stage.v1","version":manifest.sha256,
            "sourceIdentity":identity,"verifiedAtMs":chrono::Utc::now().timestamp_millis(),
            "installed":false,"existingRootsChanged":false
        }))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&copied, std::fs::Permissions::from_mode(0o500))?;
            for name in ["manifest.json", "ready.json"] {
                std::fs::set_permissions(staging.join(name),std::fs::Permissions::from_mode(0o400))?;
            }
        }
        storage::sync_directory(&staging)?;
        std::fs::rename(&staging,&destination)?;
        storage::sync_directory(&versions)?;
        Ok::<_,Box<dyn std::error::Error+Send+Sync>>(json!({"phase":"staged",
            "version":manifest.sha256,"runtime":manifest.runtime,"reused":false,
            "installed":false,"existingRootsChanged":false}))
    }.await;
    if result.is_err() {
        let _ = std::fs::remove_dir_all(&staging);
    }
    result
}

pub fn select(store: &Path, version: &str) -> Result<Value> {
    let selected = retained(store, version)?;
    let path = store.join("selection.json");
    let _lease = storage::lock(&store.join("selection.lock"))?;
    let previous: Option<Value> = storage::read_json(&path).ok();
    let receipt = json!({"schema":"ox.runtime.selection.v1","version":version,
        "previous":previous.as_ref().and_then(|value|value["version"].as_str()),
        "runtime":selected.runtime,"scope":"control_start_only",
        "existingRootsChanged":false,"installedLauncherChanged":false});
    storage::atomic_json(&path,&receipt)?;
    Ok(receipt)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplaceRequest {
    pub socket: PathBuf,
    pub target: crate::agent::identity::Expected,
    pub version: String,
    pub previous_version: String,
    pub policy: crate::agent::drain::DrainPolicy,
    pub deadline_ms: u64,
}

#[cfg(unix)]
pub async fn start(manifest: &Manifest, session: &Path, cwd: &Path) -> Result<Value> {
    use super::client;
    use std::process::Stdio;
    let lease = storage::regular(session, 256 * 1024 * 1024)?;
    crate::session::writer_lease::try_lock(&lease)?;
    let mut journal = lease;
    let before = manifest::check_journal(&mut journal)?;
    drop(journal);
    let manifest_path = manifest.runtime.parent().ok_or("staged path has no parent")?.join("manifest.json");
    let control_root = storage::root()?;
    let mut child = tokio::process::Command::new(&manifest.runtime)
        .arg("rpc").arg("--session").arg(session).current_dir(cwd)
        .env("OX_ROOT_DETACH","1").env("OX_CONTROL_MANIFEST",manifest_path)
        .env("OX_HOME",control_root.parent().ok_or("control root has no parent")?)
        .env_remove("OX_CHILD_LIMITS").env_remove("OX_AGENT_SCOPE")
        .stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::null())
        .spawn()?;
    let pid = child.id().ok_or("new root PID missing")?;
    let mut stdout = child.stdout.take().ok_or("new root startup pipe missing")?;
    let announcement = match tokio::time::timeout(Duration::from_secs(15),client::read(&mut stdout)).await {
        Ok(Ok(value)) => value,
        _ => {
            return Err(format!("replacement startup unknown for PID {pid}; inspect inventory before retry").into());
        }
    };
    drop(stdout);
    if announcement["runtimeIdentity"]["pid"] != pid {
        return Err("replacement announcement identity mismatch; no automatic retry".into());
    }
    let socket = PathBuf::from(announcement["socket"].as_str().ok_or("replacement socket missing")?);
    let root = client::probe(&socket).await?;
    if root.process.pid != pid || root.session_file != session {
        return Err("replacement process readback mismatch; no automatic retry".into());
    }
    let snapshot = client::snapshot(&socket,&root.target).await?;
    let mut reader = storage::regular(session,256 * 1024 * 1024)?;
    let after = manifest::check_journal(&mut reader)?;
    Ok(json!({"phase":"running","root":root,"snapshot":snapshot,
        "journalBefore":before,"journalAfter":after,"journalPrefixPreserved":true,"rawCommandsReplayed":0}))
}

#[cfg(unix)]
async fn drain(root: &super::client::Root, request: &ReplaceRequest) -> Result<Value> {
    use super::client;
    let (mut stream, now) = client::connect(&root.socket).await?;
    if now.target != request.target {
        return Err("root changed before drain admission".into());
    }
    let request_id = uuid::Uuid::new_v4().to_string();
    client::write(&mut stream,&json!({"type":"drain","id":request_id,
        "target":request.target,"policy":request.policy,"deadlineMs":request.deadline_ms})).await?;
    let admission = tokio::time::timeout(client::IO_TIMEOUT,client::read(&mut stream)).await??;
    if admission["success"] != true {
        return Err(format!("drain refused: {}",admission["error"]).into());
    }
    let operation_id = admission["data"]["drainOperationId"].as_str()
        .or_else(|| admission["data"]["operationId"].as_str())
        .filter(|id| !id.is_empty()).ok_or("drain operation identity missing")?.to_owned();
    let deadline = tokio::time::Instant::now() + Duration::from_millis(request.deadline_ms + 10_000);
    loop {
        let response = tokio::time::timeout_at(deadline,client::read(&mut stream)).await
            .map_err(|_|"drain settlement unknown; root is not replaced")??;
        if response["command"] == "shutdown_settled" || response["command"] == "drain_settled" {
            let data = &response["data"];
            if data["reason"] != "staged_update" || data["drainOperationId"] != operation_id
                || data["sessionId"] != request.target.session_id
                || data["sessionGeneration"] != request.target.session_generation {
                return Err("drain superseded or target changed; explicit stop is preserved and root is not replaced".into());
            }
            if response["success"] != true || data["engineStopped"] != true
                || data["journaled"] != true || data["nativeToolCustodyPending"] != 0
                || data["childCustodyUncertain"] != false || data["childCustodyPending"] != false
                || data["runtimeIdentity"]["instanceId"] != request.target.instance_id {
                return Err("drain did not prove complete durable settlement; root is not replaced".into());
            }
            return Ok(data.clone());
        }
        if response["data"]["phase"] == "drain_timed_out" || response["success"] == false {
            return Err("drain expired or failed; root is not replaced".into());
        }
    }
}

#[cfg(unix)]
pub async fn replace(store: &Path, request: &ReplaceRequest) -> Result<Value> {
    use super::{client,process};
    if !(100..=300_000).contains(&request.deadline_ms) { return Err("drain deadline out of bounds".into()); }
    let candidate = retained(store,&request.version)?;
    let root = client::probe(&request.socket).await?;
    if root.target != request.target { return Err("root identity or drain capability mismatch".into()); }
    let mut file = storage::regular(&root.session_file,256 * 1024 * 1024)?;
    let before = manifest::check_journal(&mut file)?;
    drop(file);
    let _lease = storage::lock(&store.join("replacement.lock"))?;
    let operations = store.join("operations");
    storage::directory(&operations)?;
    let receipt_path = operations.join(format!("{}.json",uuid::Uuid::new_v4()));
    let mut receipt = json!({"schema":"ox.runtime.replacement.v1","phase":"intent",
        "request":request,"oldRoot":root,"journalBefore":before,"rawCommandsReplayed":0});
    storage::create_json(&receipt_path,&receipt)?;
    let settlement = drain(&root,request).await?;
    receipt["settlement"] = settlement;
    receipt["phase"] = json!("engine_settled");
    storage::atomic_json(&receipt_path,&receipt)?;
    tokio::time::timeout(Duration::from_secs(10),async {
        loop {
            if process::exited(&root.process)? { return Ok::<(),Box<dyn std::error::Error+Send+Sync>>(()); }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }).await.map_err(|_|"old process exit unknown; replacement is not started")??;
    let journal = storage::regular(&root.session_file,256 * 1024 * 1024)?;
    crate::session::writer_lease::try_lock(&journal)
        .map_err(|_|"old writer lease remains held; replacement is not started")?;
    drop(journal);
    receipt["oldProcessExited"] = json!(true);
    receipt["oldWriterLeaseReleased"] = json!(true);
    receipt["phase"] = json!("old_released");
    storage::atomic_json(&receipt_path,&receipt)?;
    let replacement = start(&candidate,&root.session_file,&root.cwd).await?;
    if replacement["root"]["target"]["sessionId"] != root.target.session_id {
        return Err("replacement did not retain session and mint a new boot identity".into());
    }
    receipt["replacement"] = replacement;
    receipt["phase"] = json!("replaced");
    receipt["receiptPath"] = json!(receipt_path);
    storage::atomic_json(&receipt_path,&receipt)?;
    Ok(receipt)
}
