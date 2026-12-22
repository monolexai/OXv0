use crate::Result;
use serde::{de::DeserializeOwned, Serialize};
use sha2::{Digest, Sha256};
use std::{fs::{File, OpenOptions}, io::{Read, Write}, path::{Path, PathBuf}};

pub const MAX_JSON: u64 = 1024 * 1024;
pub const MAX_ARTIFACT: u64 = 1024 * 1024 * 1024;

pub fn root() -> Result<PathBuf> {
    let home = ox_protocol::paths::home_directory().ok_or("HOME or USERPROFILE required")?;
    Ok(std::path::absolute(ox_protocol::paths::ox_root(&home).join("control"))?)
}

pub fn regular(path: &Path, limit: u64) -> Result<File> {
    let metadata = std::fs::metadata(path)?;
    if !metadata.is_file() || metadata.len() > limit {
        return Err("expected a bounded regular file, never a symlink".into());
    }
    let mut options = OpenOptions::new();
    options.read(true);
    let file = options.open(path)?;
    Ok(file)
}

pub fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    let file = regular(path, MAX_JSON)?;
    let mut bytes = Vec::new();
    file.take(MAX_JSON + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > MAX_JSON { return Err("JSON exceeds control bound".into()); }
    Ok(serde_json::from_slice(&bytes)?)
}

pub fn hash_file(path: &Path) -> Result<String> {
    let mut file = regular(path, MAX_ARTIFACT)?;
    let mut digest = Sha256::new();
    let mut bytes = [0u8; 64 * 1024];
    loop {
        let count = file.read(&mut bytes)?;
        if count == 0 { break; }
        digest.update(&bytes[..count]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

pub fn hex(value: &str, length: usize) -> bool {
    value.len() == length && value.bytes().all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

pub fn directory(path: &Path) -> Result<()> {
    std::fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

pub fn lock(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(path)?;
    file.lock()?;
    Ok(file)
}

pub fn create_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(value)?;
    if bytes.len() as u64 > MAX_JSON { return Err("control JSON exceeds bound".into()); }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    file.write_all(&bytes)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    Ok(())
}

pub fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let parent = path.parent().ok_or("control file has no parent")?;
    let temporary = parent.join(format!(".{}.json", uuid::Uuid::new_v4()));
    create_json(&temporary, value)?;
    if let Err(error) = std::fs::rename(&temporary, path) {
        let _ = std::fs::remove_file(&temporary);
        return Err(error.into());
    }
    sync_directory(parent)
}

pub fn sync_directory(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}
