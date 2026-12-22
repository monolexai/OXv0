use crate::Result;
use serde_json::{json, Value};
use std::path::Path;
use tokio::sync::watch;

const MAX_SCAN: usize = 100_000;

pub fn execute(
    args: &Value,
    cwd: &Path,
    cancel: &watch::Receiver<bool>,
) -> Result<(String, Value)> {
    let input = match args.get("path") {
        None => ".",
        Some(value) => value.as_str().ok_or("ls path must be a string")?,
    };
    let path = super::paths::resolve(if input.is_empty() { "." } else { input }, cwd)?;
    let limit = match args.get("limit") {
        None => 500,
        Some(value) => value
            .as_u64()
            .filter(|n| *n > 0 && *n <= MAX_SCAN as u64)
            .ok_or("ls limit must be an integer between 1 and 100000")?
            as usize,
    };
    cancelled(cancel)?;
    if !std::fs::metadata(&path)?.is_dir() {
        return Err(format!("Not a directory: {}", path.display()).into());
    }
    let mut entries = Vec::new();
    let mut name_bytes = 0usize;
    for entry in std::fs::read_dir(&path)? {
        cancelled(cancel)?;
        let Ok(entry) = entry else { continue; };
        let Ok(name) = entry.file_name().into_string() else { continue; };
        name_bytes += name.len();
        if entries.len() >= MAX_SCAN || name_bytes > 8 * 1024 * 1024 {
            return Err("ls directory exceeds scan limit (100000 entries or 8 MiB names)".into());
        }
        entries.push(name);
    }
    let collator = icu_collator::Collator::try_new(Default::default(), Default::default())
        .map_err(|_| "could not initialize directory collation")?;
    let mut entries: Vec<_> = entries
        .into_iter()
        .map(|name| (name.to_lowercase(), name))
        .collect();
    entries.sort_by(|a, b| collator.compare(&a.0, &b.0));
    cancelled(cancel)?;
    let mut results = Vec::new();
    let mut entry_limit = false;
    for (_, name) in entries {
        cancelled(cancel)?;
        if results.len() >= limit {
            entry_limit = true;
            break;
        }
        let Ok(metadata) = std::fs::metadata(path.join(&name)) else {
            continue;
        };
        results.push(if metadata.is_dir() { name + "/" } else { name });
    }
    if results.is_empty() {
        return Ok(("(empty directory)".into(), Value::Null));
    }
    format(results, limit, entry_limit)
}

fn cancelled(cancel: &watch::Receiver<bool>) -> Result<()> {
    if *cancel.borrow() {
        Err("tool execution aborted".into())
    } else {
        Ok(())
    }
}

fn format(results: Vec<String>, limit: usize, entry_limit: bool) -> Result<(String, Value)> {
    let raw = results.join("\n");
    let (mut output, truncation) = super::truncate::head_bytes(&raw);
    let mut details = json!({});
    let mut notices = Vec::new();
    if entry_limit {
        details["entryLimitReached"] = json!(limit);
        notices.push(format!(
            "{limit} entries limit reached. Use limit={} for more",
            limit * 2
        ));
    }
    if let Some(truncation) = truncation {
        details["truncation"] = truncation;
        notices.push("50.0KB limit reached".into());
    }
    if !notices.is_empty() {
        output.push_str(&format!("\n\n[{}]", notices.join(". ")));
    }
    if details.as_object().unwrap().is_empty() {
        details = Value::Null;
    }
    Ok((output, details))
}

