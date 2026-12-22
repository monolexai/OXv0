use super::{startup, tree::Session};
use crate::Result;
use std::path::{Path, PathBuf};

#[derive(Debug)]
pub struct MissingCwd {
    pub stored: String,
    pub fallback: String,
}
impl std::fmt::Display for MissingCwd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "session cwd does not exist: {}", self.stored)
    }
}
impl std::error::Error for MissingCwd {}

pub fn import(source: &Path, cwd_override: Option<&Path>) -> Result<Session> {
    let source = Session::read_snapshot(&source.canonicalize()?)?;
    let cwd = effective_cwd(&source, cwd_override)?;
    Session::import_snapshot(&source, &startup::new_path(&cwd)?, &cwd)
}

pub fn effective_cwd(session: &Session, cwd_override: Option<&Path>) -> Result<PathBuf> {
    let stored = session.header["cwd"]
        .as_str()
        .ok_or("missing session cwd")?;
    let requested = cwd_override.unwrap_or_else(|| Path::new(stored));
    if !requested.is_dir() {
        return Err(Box::new(MissingCwd {
            stored: requested.display().to_string(),
            fallback: std::env::current_dir()?.display().to_string(),
        }));
    }
    Ok(requested.canonicalize()?)
}
