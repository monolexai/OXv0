use super::tree::Session;
use crate::Result;
use serde_json::{json, Value};
use std::path::Path;

pub fn name(session: &Session) -> Option<&str> {
    session
        .entries()
        .iter()
        .rev()
        .find(|entry| entry["type"] == "session_info")
        .and_then(|entry| entry["name"].as_str())
        .map(str::trim)
        .filter(|name| !name.is_empty())
}

pub fn rename(active: &mut Session, requested: Option<&Path>, raw: &str) -> Result<Value> {
    let normalized = ox_protocol::session_name::normalize(raw);
    if normalized.is_empty() {
        return Err("Session name cannot be empty".into());
    }
    let current = match requested {
        Some(path) => path.canonicalize()? == active.path.canonicalize()?,
        None => true,
    };
    if current {
        active.append("session_info", json!({"name":normalized}))?;
    } else {
        let mut target = Session::open(requested.ok_or("missing session path")?)?;
        target.append("session_info", json!({"name":normalized}))?;
    }
    Ok(json!({"name":normalized,"currentSession":current}))
}
