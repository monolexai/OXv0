use crate::Result;
use serde_json::Value;
use std::{io::{BufRead, BufReader}, path::{Path, PathBuf}, time::SystemTime};

pub fn is_path(value: &str) -> bool {
    value.contains('/') || value.contains('\\') || value.ends_with(".jsonl")
}

pub fn resolve(value: &str, cwd: &Path, directory: &Path) -> Result<PathBuf> {
    if is_path(value) { return Ok(cwd.join(value)); }
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(&byte)) {
        return Err("invalid session ID or prefix".into());
    }
    let mut matches = matching(value, directory);
    if matches.is_empty() && std::env::var_os("OX_CODING_AGENT_SESSION_DIR").is_none_or(|dir| dir.is_empty()) {
        if let Some(root) = directory.parent() {
            for project in std::fs::read_dir(root).into_iter().flatten().flatten() {
                matches.extend(matching(value, &project.path()));
            }
        }
    }
    matches.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)).then_with(|| a.2.cmp(&b.2)));
    matches.into_iter().next().map(|(_, _, path)| path)
        .ok_or_else(|| "no session matches this ID".into())
}

fn matching(value: &str, directory: &Path) -> Vec<(bool, SystemTime, PathBuf)> {
    let mut matches = Vec::new();
    for entry in std::fs::read_dir(directory).into_iter().flatten().flatten() {
        let path = entry.path();
        if !path.is_file() || path.extension().is_none_or(|ext| ext != "jsonl") { continue; }
        let Some(id) = header_id(&path) else { continue; };
        if id.starts_with(value) {
            matches.push((id == value, entry.metadata().and_then(|metadata| metadata.modified()).unwrap_or(SystemTime::UNIX_EPOCH), path));
        }
    }
    matches
}

fn header_id(path: &Path) -> Option<String> {
    let file = std::fs::File::open(path).ok()?;
    let mut bytes = Vec::new();
    BufReader::new(file).read_until(b'\n', &mut bytes).ok()?;
    let header: Value = serde_json::from_slice(&bytes).ok()?;
    if header["schema"] == ox_protocol::canonical::journal::SCHEMA {
        return header["session_id"].as_str().filter(|id|!id.is_empty()).map(str::to_owned);
    }
    if header["type"] != "session" { return None; }
    header["id"].as_str().filter(|id| !id.is_empty()).map(str::to_owned)
}
