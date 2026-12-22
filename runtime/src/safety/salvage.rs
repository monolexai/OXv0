use std::{
    fs,
    path::{Path, PathBuf},
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SalvageReceipt {
    pub worktree_id: String,
    pub timestamp: String,
    pub salvage_path: PathBuf,
    pub dirty_files: Vec<String>,
}

pub fn is_volatile_path(path: &Path) -> bool {
    let s = path.to_string_lossy();
    s.starts_with("/tmp")
        || s.starts_with("/private/tmp")
        || s.starts_with(std::env::temp_dir().to_string_lossy().as_ref())
}

pub fn salvage_dirty_worktree(
    repo_root: &Path,
    worktree_dir: &Path,
    worktree_id: &str,
) -> Result<Option<SalvageReceipt>, String> {
    if !worktree_dir.exists() {
        return Ok(None);
    }

    let output = std::process::Command::new("git")
        .arg("-C")
        .arg(worktree_dir)
        .arg("status")
        .arg("--porcelain")
        .output()
        .map_err(|e| format!("failed to run git status: {e}"))?;

    let stdout = String::from_utf8_lossy(&output.stdout);
    let mut dirty_files = Vec::new();
    for line in stdout.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some(rel_path) = trimmed.get(3..).map(str::trim) {
            dirty_files.push(rel_path.trim_matches('"').to_string());
        }
    }

    if dirty_files.is_empty() {
        return Ok(None);
    }

    let timestamp = chrono::Utc::now().to_rfc3339();
    let sanitize_id = worktree_id.replace(['/', '\\', ' ', ':'], "_");
    let salvage_dir = repo_root
        .join(".ox")
        .join("salvage")
        .join(format!("{sanitize_id}_{}", chrono::Utc::now().timestamp_millis()));
    fs::create_dir_all(&salvage_dir).map_err(|e| e.to_string())?;

    for rel in &dirty_files {
        let src = worktree_dir.join(rel);
        if src.is_file() {
            let dst = salvage_dir.join(rel);
            if let Some(parent) = dst.parent() {
                let _ = fs::create_dir_all(parent);
            }
            let _ = fs::copy(&src, &dst);
        }
    }

    let receipt = SalvageReceipt {
        worktree_id: worktree_id.to_string(),
        timestamp: timestamp.clone(),
        salvage_path: salvage_dir.clone(),
        dirty_files: dirty_files.clone(),
    };

    let manifest_path = repo_root.join(".ox").join("salvage").join("manifest.log");
    if let Ok(mut file) = fs::OpenOptions::new().create(true).append(true).open(&manifest_path) {
        use std::io::Write;
        let line = serde_json::json!({
            "worktree_id": receipt.worktree_id,
            "timestamp": receipt.timestamp,
            "salvage_path": receipt.salvage_path,
            "dirty_files": receipt.dirty_files,
        });
        let _ = writeln!(file, "{}", line);
    }

    Ok(Some(receipt))
}

