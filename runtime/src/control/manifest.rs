use super::storage;
use crate::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, fs::File, io::{BufRead, BufReader, Read, Seek, SeekFrom}, path::{Path, PathBuf}, process::Stdio, time::Duration};

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct Compatibility {
    pub protocol_min: u32,
    pub protocol_max: u32,
    pub read_schemas: BTreeSet<String>,
    pub write_schemas: BTreeSet<String>,
}

impl Compatibility {
    pub fn current() -> Self {
        let schemas = [ox_protocol::canonical::journal::SCHEMA,
            ox_protocol::canonical::agents::SCHEMA, "ox.execution.v1",
            "ox.output_turn.v1", "ox.admission.v1", "ox.control.v1", "ox.auth-policy.v1",
            "ox.hook.v1", "ox.stateful-tools.v1", "ox.auth-dispatch.v1+ticket.v1"]
            .into_iter().map(str::to_owned).collect();
        Self { protocol_min: ox_protocol::ui::UI_PROTOCOL,
            protocol_max: ox_protocol::ui::UI_PROTOCOL,
            read_schemas: schemas, write_schemas: [
                ox_protocol::canonical::journal::SCHEMA,
                ox_protocol::canonical::agents::SCHEMA, "ox.execution.v1",
                "ox.output_turn.v1", "ox.admission.v1", "ox.control.v1", "ox.auth-policy.v1",
                "ox.hook.v1", "ox.stateful-tools.v1", "ox.auth-dispatch.v1+ticket.v1",
            ].into_iter().map(str::to_owned).collect() }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub schema: String,
    pub runtime: PathBuf,
    pub sha256: String,
    pub source_revision: String,
    pub source_sha256: String,
    pub dependency_lock_sha256: String,
    pub compatibility: Compatibility,
    pub require_signature: bool,
}

pub fn identity() -> Value {
    json!({"schema":"ox.runtime.identity.v1", "runtimeIdentity":crate::agent::identity::runtime(),
        "dependencyLockSha256":format!("{:x}",Sha256::digest(include_bytes!("../../../Cargo.lock"))),
        "compatibility":Compatibility::current()})
}

pub async fn executable_identity(path: &Path) -> Result<Value> {
    use tokio::io::AsyncReadExt;
    let mut child = tokio::process::Command::new(path)
        .args(["control", "identity"])
        .env_remove("OX_ROOT_DETACH").env_remove("OX_CHILD_LIMITS")
        .stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::null())
        .kill_on_drop(true).spawn()?;
    let mut stdout = child.stdout.take().ok_or("identity stdout unavailable")?.take(storage::MAX_JSON + 1);
    let mut bytes = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), stdout.read_to_end(&mut bytes)).await??;
    let status = tokio::time::timeout(Duration::from_secs(5), child.wait()).await??;
    if !status.success() || bytes.len() as u64 > storage::MAX_JSON {
        return Err("candidate must support bounded native control identity".into());
    }
    Ok(serde_json::from_slice(&bytes)?)
}

pub async fn verify(manifest: &Manifest, runtime: &Path) -> Result<Value> {
    if storage::hash_file(runtime)? != manifest.sha256 { return Err("artifact SHA-256 mismatch".into()); }
    if manifest.require_signature {
        #[cfg(target_os = "macos")]
        {
            let status = tokio::time::timeout(Duration::from_secs(15), tokio::process::Command::new("/usr/bin/codesign")
                .args(["--verify", "--strict"]).arg(runtime).stdin(Stdio::null())
                .stdout(Stdio::null()).stderr(Stdio::null()).kill_on_drop(true).status()).await??;
            if !status.success() { return Err("required artifact signature verification failed".into()); }
        }
        #[cfg(not(target_os = "macos"))]
        return Err("required signature verifier is unavailable on this platform".into());
    }
    executable_identity(runtime).await
}

pub fn check_journal(file: &mut File) -> Result<Value> {
    file.seek(SeekFrom::Start(0))?;
    let mut reader = BufReader::new(&mut *file);
    let mut records = 0u64;
    let mut schemas = BTreeSet::new();
    let mut digest = Sha256::new();
    let mut frontier = Value::Null;
    let mut total = 0u64;
    loop {
        let mut line = Vec::new();
        let count = (&mut reader).take(8 * 1024 * 1024 + 1).read_until(b'\n', &mut line)?;
        if count == 0 { break; }
        total += count as u64;
        if line.len() > 8 * 1024 * 1024 || total > 256 * 1024 * 1024 || line.last() != Some(&b'\n') {
            return Err("journal is incomplete or exceeds bounded compatibility inspection; no writer admitted".into());
        }
        let row: Value = serde_json::from_slice(&line)?;
        let schema = row["schema"].as_str().ok_or("only canonical journals may be resumed by staged control")?;
        schemas.insert(schema.to_owned());
        if let Some(schema) = row["body"]["payload"]["schema"].as_str() {
            schemas.insert(schema.to_owned());
        }
        if let Some(schema) = row["body"]["record"]["schema"].as_str() {
            schemas.insert(schema.to_owned());
        }
        if let Some(schema) = row["body"]["value"]["schema"].as_str() {
            schemas.insert(schema.to_owned());
        }
        if row["body"]["kind"] == "lifecycle" && row["body"]["name"] == "auth_dispatch" {
            if let (Some(version), Some(ticket)) = (row["body"]["payload"]["schemaVersion"].as_u64(),
                row["body"]["payload"]["ticket"]["schemaVersion"].as_u64()) {
                schemas.insert(format!("ox.auth-dispatch.v{version}+ticket.v{ticket}"));
            }
        }
        if let Some(required) = row["body"]["payload"]["mandatorySchemas"].as_array() {
            for schema in required.iter().filter_map(Value::as_str) {
                schemas.insert(schema.to_owned());
            }
        }
        if let Some(required) = row["body"]["value"]["mandatorySchemas"].as_array() {
            for schema in required.iter().filter_map(Value::as_str) {
                schemas.insert(schema.to_owned());
            }
        }
        records += 1;
        digest.update(&line);
        frontier = json!({"sequence":row["sequence"],"digest":row["digest"]});
    }
    drop(reader);
    file.seek(SeekFrom::Start(0))?;
    if records == 0 { return Err("empty journal cannot be replaced".into()); }
    Ok(json!({"records":records,"bytes":total,"schemas":schemas,
        "sha256":format!("{:x}",digest.finalize()),"frontier":frontier}))
}
