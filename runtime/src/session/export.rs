use super::tree::Session;
use crate::Result;
use serde_json::{json, Value};
use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};

pub fn jsonl(session: &Session, destination: &Path) -> Result<Value> {
    write(session, destination, |file| {
        let mut source=File::open(&session.path)?;
        std::io::copy(&mut source,file)?;
        Ok(())
    })
}

pub(super) fn write(session: &Session, destination: &Path, render: impl FnOnce(&mut File) -> Result<()>) -> Result<Value> {
    let destination = if destination.is_absolute() {
        destination.to_owned()
    } else {
        std::env::current_dir()?.join(destination)
    };
    let existing = match std::fs::symlink_metadata(&destination) {
        Ok(_) => {
            if destination.canonicalize()? == session.path.canonicalize()? {
                return Err("cannot export over the active session".into());
            }
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&destination)?;
            file.try_lock()?;
            Some(file)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    let parent = destination.parent().ok_or("export path has no parent")?;
    std::fs::create_dir_all(parent)?;
    let temp = parent.join(format!(".export-{}.tmp", uuid::Uuid::new_v4()));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&temp)?;
    let _cleanup = Temporary(temp.clone());
    render(&mut file)?;
    file.sync_all()?;
    std::fs::rename(&temp, &destination)?;
    #[cfg(unix)]
    File::open(parent)?.sync_all()?;
    drop(existing);
    Ok(json!({"path":destination}))
}

struct Temporary(PathBuf);
impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
