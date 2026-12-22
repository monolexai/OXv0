use super::tree::{default_path, Session};
use crate::Result;
use std::path::{Path, PathBuf};

pub fn open(mut args: impl Iterator<Item = String>, cwd: &Path) -> Result<Session> {
    let requested = match args.next() {
        Some(flag) if flag == "--session" => {
            Some(args.next().ok_or("--session needs a JSONL path")?)
        }
        Some(path) if !path.starts_with('-') => Some(path),
        Some(_) => return Err("unsupported runtime argument".into()),
        None => None,
    };
    if args.next().is_some() {
        return Err("unexpected runtime argument".into());
    }
    if let Some(path) = requested {
        let path = if super::lookup::is_path(&path) { cwd.join(path) }
            else { super::lookup::resolve(&path, cwd, &directory(cwd)?)? };
        return Session::open(&path);
    }
    Session::create(&new_path(cwd)?, cwd)
}

pub fn new_path(cwd: &Path) -> Result<PathBuf> {
    let home = ox_protocol::paths::home_directory().unwrap_or_default();
    let default = default_path(&home, cwd);
    Ok(directory(cwd)?.join(default.file_name().ok_or("missing session filename")?))
}

pub fn directory(cwd: &Path) -> Result<PathBuf> {
    Ok(if let Some(dir) = env_path("OX_CODING_AGENT_SESSION_DIR") {
        dir
    } else {
        let home = ox_protocol::paths::home_directory().ok_or("HOME or USERPROFILE required for session storage")?;
        ox_protocol::paths::sessions_root(&home, env_path("OX_CODING_AGENT_DIR").as_deref())
            .join(ox_protocol::paths::encoded_cwd(cwd))
    })
}

fn env_path(name: &str) -> Option<PathBuf> {
    std::env::var(name)
        .ok()
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}
