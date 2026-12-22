use super::model_registry::Model;
use ox_ai::model_store::applied::{AppliedPointer, parse_catalog, load_applied, applied_pointer_path, snapshot_path,
    hex_sha256, read_regular, read_json, APPLIED_SCHEMA, MAX_PAYLOAD};
pub use ox_ai::model_store::applied::applied_models;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

const PACKAGE: &str = "ox-model-catalog";

#[derive(Deserialize)]
struct ManagerState {
    installed: BTreeMap<String, ManagerInstall>,
}

#[derive(Deserialize)]
struct ManagerInstall {
    install_root: String,
}

#[derive(Deserialize)]
struct InstalledFile {
    sha256: String,
}

#[derive(Deserialize)]
struct OpenClisPointer {
    version: String,
    build: String,
    archive_sha256: String,
    files: BTreeMap<String, InstalledFile>,
}

struct VerifiedInstall {
    version: String,
    build: String,
    archive_sha256: String,
    payload_sha256: String,
    codex_catalog_client_version: Option<String>,
    payload: Vec<u8>,
    models: Vec<Model>,
}

fn manager_home() -> Result<PathBuf, String> {
    let home = if let Some(path) = std::env::var_os("OPENCLIS_HOME") {
        PathBuf::from(path)
    } else {
        let home = std::env::var_os("HOME").or_else(|| std::env::var_os("USERPROFILE"))
            .ok_or("HOME or USERPROFILE required for OpenCLIs dataset")?;
        PathBuf::from(home).join(".openclis")
    };
    if !home.is_absolute() { return Err("OpenCLIs home must be absolute".into()); }
    Ok(home)
}

fn routable(models: &[Model]) -> Result<(), String> {
    models.iter().try_for_each(|model| super::auth::route(&model.provider, &model.id).map(|_| ()))
}

fn verified_install() -> Result<Option<VerifiedInstall>, String> {
    let home = manager_home()?;
    let state_path = home.join("state.json");
    if !state_path.exists() { return Ok(None); }
    let (state, _): (ManagerState, _) = read_json(&state_path, 8 * MAX_PAYLOAD)?;
    let Some(installed) = state.installed.get(PACKAGE) else { return Ok(None); };
    let root = PathBuf::from(&installed.install_root);
    let canonical_pointer_path = home.join("datasets").join(PACKAGE).join("current.json");
    let (pointer, _): (OpenClisPointer, _) = read_json(&canonical_pointer_path, 64 * 1024)?;
    let active = root.join("versions").join(&pointer.version).join(&pointer.build);
    let pointer_file = pointer.files.get("catalog").ok_or("OpenCLIs catalog pointer is missing")?;
    let payload_path = active.join("catalog.json");
    let payload = read_regular(&payload_path, MAX_PAYLOAD)?;
    let catalog = parse_catalog(&payload)?;
    Ok(Some(VerifiedInstall {
        version: pointer.version, build: pointer.build,
        archive_sha256: pointer.archive_sha256,
        payload_sha256: pointer_file.sha256.clone(),
        codex_catalog_client_version: catalog.codex_catalog_client_version,
        payload, models: catalog.models.into_iter().filter(|model| super::auth::route(&model.provider, &model.id).is_ok()).collect(),
    }))
}

fn agent_dir() -> Result<PathBuf, String> {
    let cwd = std::env::current_dir().map_err(|error| error.to_string())?;
    let config = crate::resources::Config::from_env(&cwd)?;
    if !config.agent_dir.is_absolute() { return Err("OX agent directory must be absolute".into()); }
    Ok(config.agent_dir)
}

pub fn codex_catalog_client_version() -> Result<String, String> {
    let agent_dir = agent_dir()?;
    codex_catalog_client_version_in(&agent_dir)
}

pub(crate) fn codex_catalog_client_version_in(agent_dir: &Path) -> Result<String, String> {
    super::model_cache::client_version("openai-codex", agent_dir)
}

pub(crate) fn codex_client_version_in(agent_dir: &Path, refresh: bool) -> Result<ox_ai::codex_client::Version, String> {
    super::model_cache::codex_client_version(agent_dir, refresh)
}

fn cache_payload_identity(bytes: &[u8], provider: &str, expected: Option<&super::model_cache::Scope>) -> Result<Value, String> {
    let loaded = super::model_cache::load(bytes, provider, expected)?;
    let models = loaded.models.as_ref().unwrap_or(&loaded.descriptions);
    let scope = models.first().and_then(|model| model.catalog_scope.as_ref());
    let scope_identity = scope.map(|scope| serde_json::to_vec(scope)
        .map(|bytes| json!({"sha256":hex_sha256(&bytes),"redacted":true}))
        .map_err(|_| "model cache scope identity encoding failed".to_owned())).transpose()?;
    let status = if loaded.models.is_some() {
        if scope.zip(expected).is_some_and(|(cached, current)| cached.client_version != current.client_version) { "stale_version" }
        else { "current" }
    }
        else if scope.is_some() { "stale_scope" } else { "legacy_unverified" };
    Ok(json!({"schemaVersion":scope.map(|_| 1),"models":models.len(),
        "admittedModels":loaded.models.as_ref().map_or(0, Vec::len),
        "status":status,"scopeIdentity":scope_identity,"clientVersion":scope.map(|scope| &scope.client_version),
        "diagnostic":loaded.diagnostic,"error":Value::Null}))
}

fn cache_identity_with(path: &Path, provider: &str,
    expected: impl FnOnce() -> Result<Option<super::model_cache::Scope>, String>) -> Value {
    if !path.exists() { return Value::Null; }
    match read_regular(path, MAX_PAYLOAD) {
        Ok(bytes) => {
            let modified = fs::metadata(path).ok().and_then(|metadata| metadata.modified().ok())
                .and_then(|time| time.duration_since(UNIX_EPOCH).ok()).map(|time| time.as_secs());
            let parsed = cache_payload_identity(&bytes, provider, None).and_then(|mut identity| {
                if !identity["scopeIdentity"].is_null() {
                    match expected() {
                        Ok(expected) => return cache_payload_identity(&bytes, provider, expected.as_ref()),
                        Err(error) => {
                            identity["status"] = json!("owner_unavailable");
                            identity["diagnostic"] = json!("cached scope could not be compared with the auth owner; no refresh was attempted");
                            identity["error"] = json!(error);
                        }
                    }
                }
                Ok(identity)
            });
            let mut identity = parsed.unwrap_or_else(|error| json!({"status":"invalid",
                "models":Value::Null,"admittedModels":0,"scopeIdentity":Value::Null,"error":error}));
            identity["version"] = Value::Null;
            identity["sha256"] = json!(hex_sha256(&bytes));
            identity["bytes"] = json!(bytes.len());
            identity["modifiedUnixSeconds"] = json!(modified);
            identity
        }
        Err(error) => json!({"status":"invalid","error":error}),
    }
}

fn cache_identity(path: &Path, provider: &str) -> Value {
    cache_identity_with(path, provider, || {
        let agent_dir = path.parent().ok_or("provider cache has no resource directory")?;
        ox_auth::probe_auth_observation(provider).map_err(|error| error.to_string())?
            .map(|observation| super::model_cache::Scope::capture(&observation,
                super::model_cache::client_version(provider, agent_dir)?)).transpose()
    })
}

pub fn check() -> Result<Value, String> {
    let agent_dir = agent_dir()?;
    let embedded = ox_ai::model_store::CURATED_JSON.as_bytes();
    let installed = match verified_install() {
        Ok(Some(value)) => json!({"version":value.version,"build":value.build,
            "archiveSha256":value.archive_sha256,"sha256":value.payload_sha256,
            "codexCatalogClientVersion":value.codex_catalog_client_version,"models":value.models.len()}),
        Ok(None) => Value::Null,
        Err(error) => json!({"error":error}),
    };
    let applied = match load_applied(&agent_dir) {
        Ok(Some((pointer, catalog))) => json!({"version":pointer.version,"sha256":pointer.sha256,
            "codexCatalogClientVersion":catalog.codex_catalog_client_version,"models":catalog.models.len()}),
        Ok(None) => Value::Null,
        Err(error) => json!({"error":error}),
    };
    Ok(json!({"embedded":{"version":"0.0.0","sha256":hex_sha256(embedded),
        "models":super::model_registry::builtin().len()},"installed":installed,"applied":applied,
        "codexClient":codex_client_version_in(&agent_dir, false)?,
        "providerCaches":{"openai-codex":cache_identity(&agent_dir.join("codex-models.json"), "openai-codex"),
            "xai":cache_identity(&agent_dir.join("xai-models.json"), "xai")}}))
}

pub fn validate_file(path: &Path) -> Result<Value, String> {
    let bytes = read_regular(path, MAX_PAYLOAD)?;
    let catalog = parse_catalog(&bytes)?;
    routable(&catalog.models)?;
    Ok(json!({"schemaVersion":catalog.schema_version,"version":catalog.version,
        "codexCatalogClientVersion":catalog.codex_catalog_client_version,
        "sha256":hex_sha256(&bytes),"bytes":bytes.len(),"models":catalog.models.len()}))
}

pub fn update() -> Result<Value, String> {
    let status = std::process::Command::new("openclis").args(["install", PACKAGE])
        .status().map_err(|error| format!("start OpenCLIs dataset install: {error}"))?;
    if !status.success() { return Err(format!("OpenCLIs dataset install exited with {status}")); }
    let installed = verified_install()?.ok_or("OpenCLIs reported success without an installed model dataset")?;
    Ok(json!({"version":installed.version,"build":installed.build,
        "archiveSha256":installed.archive_sha256,"sha256":installed.payload_sha256,
        "codexCatalogClientVersion":installed.codex_catalog_client_version,
        "models":installed.models.len(),"applied":false}))
}

fn write_new_synced(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)
        .map_err(|error| format!("create {}: {error}", path.display()))?;
    file.write_all(bytes).map_err(|error| format!("write {}: {error}", path.display()))?;
    file.sync_all().map_err(|error| format!("sync {}: {error}", path.display()))
}

fn sync_directory(path: &Path) -> Result<(), String> {
    #[cfg(unix)]
    File::open(path).and_then(|file| file.sync_all())
        .map_err(|error| format!("sync directory {}: {error}", path.display()))?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn lock_apply(agent_dir: &Path) -> Result<File, String> {
    let directory = agent_dir.join("model-catalog");
    fs::create_dir_all(&directory).map_err(|error| format!("create {}: {error}", directory.display()))?;
    let path = directory.join("apply.lock");
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    let file = options.open(&path).map_err(|error| format!("open OX model apply lock {}: {error}", path.display()))?;
    file.lock().map_err(|error| format!("lock OX model catalog apply: {error}"))?;
    Ok(file)
}

fn write_immutable_snapshot(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path.parent().ok_or("invalid OX model snapshot path")?;
    match fs::symlink_metadata(path) {
        Ok(_) => {
            if read_regular(path, MAX_PAYLOAD)? != bytes {
                return Err("immutable OX model snapshot collision".into());
            }
            return Ok(());
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
        Err(error) => return Err(format!("inspect {}: {error}", path.display())),
    }
    let temporary = parent.join(format!(".snapshot-{}.tmp", uuid::Uuid::new_v4()));
    if let Err(error) = write_new_synced(&temporary, bytes) {
        let _ = fs::remove_file(&temporary);
        return Err(error);
    }
    let result = match fs::hard_link(&temporary, path) {
        Ok(()) => sync_directory(parent),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            match read_regular(path, MAX_PAYLOAD) {
                Ok(existing) if existing == bytes => Ok(()),
                Ok(_) => Err("immutable OX model snapshot collision".into()),
                Err(error) => Err(error),
            }
        }
        Err(error) => Err(format!("activate OX model snapshot: {error}")),
    };
    let _ = fs::remove_file(&temporary);
    result
}

pub fn apply() -> Result<Value, String> {
    let agent_dir = agent_dir()?;
    let _apply_lock = lock_apply(&agent_dir)?;
    let installed = verified_install()?.ok_or("ox-model-catalog is not installed in OpenCLIs")?;
    let pointer = AppliedPointer {
        schema: APPLIED_SCHEMA.into(), version: installed.version.clone(), sha256: installed.payload_sha256.clone(),
    };
    let snapshot = snapshot_path(&agent_dir, &pointer);
    let parent = snapshot.parent().ok_or("invalid OX model snapshot path")?;
    fs::create_dir_all(parent).map_err(|error| format!("create {}: {error}", parent.display()))?;
    write_immutable_snapshot(&snapshot, &installed.payload)?;
    let pointer_dir = applied_pointer_path(&agent_dir).parent().ok_or("invalid OX model pointer path")?.to_path_buf();
    let bytes = serde_json::to_vec_pretty(&pointer).map_err(|error| error.to_string())?;
    let temporary = pointer_dir.join(format!(".applied-{}.tmp", uuid::Uuid::new_v4()));
    if let Err(error) = write_new_synced(&temporary, &bytes) {
        let _ = fs::remove_file(&temporary);
        return Err(error);
    }
    if let Err(error) = fs::rename(&temporary, applied_pointer_path(&agent_dir)) {
        let _ = fs::remove_file(&temporary);
        return Err(format!("pin OX model catalog: {error}"));
    }
    sync_directory(&pointer_dir).map_err(|error| format!(
        "OX applied pointer changed but durability sync failed; inspect model-catalog check: {error}"))?;
    Ok(json!({"version":pointer.version,"sha256":pointer.sha256,
        "codexCatalogClientVersion":installed.codex_catalog_client_version,
        "models":installed.models.len(),"applied":true}))
}
