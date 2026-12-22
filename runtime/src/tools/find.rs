use crate::Result;
use serde_json::{json, Value};
use std::path::Path;
use tokio::sync::watch;

pub fn execute(
    args: &Value,
    cwd: &Path,
    cancel: &watch::Receiver<bool>,
) -> Result<(String, Value)> {
    let pattern = args["pattern"]
        .as_str()
        .ok_or("find pattern must be a string")?;
    let directory = match args.get("path") {
        None => ".",
        Some(value) => value.as_str().ok_or("find path must be a string")?,
    };
    let root = super::paths::resolve(if directory.is_empty() { "." } else { directory }, cwd)?;
    let limit = match args.get("limit") {
        None => 1000,
        Some(value) => value
            .as_u64()
            .filter(|value| *value > 0 && *value <= 100_000)
            .ok_or("find limit must be an integer between 1 and 100000")?
            as usize,
    };
    check_cancel(cancel)?;
    if !root.is_dir() {
        return Err("find requires an existing directory".into());
    }
    let full_path = pattern.contains('/');
    let effective =
        if full_path && !pattern.starts_with('/') && !pattern.starts_with("**/") && pattern != "**"
        {
            format!("**/{pattern}")
        } else {
            pattern.to_owned()
        };
    let matcher = super::glob::compile(&effective)?;
    let inside_repo = root.ancestors().any(|path| path.join(".git").exists());
    let mut builder = ignore::WalkBuilder::new(&root);
    builder
        .hidden(false)
        .follow_links(false)
        .require_git(inside_repo)
        .add_custom_ignore_filename(".fdignore");
    let mut results = Vec::new();
    let mut bytes = 0usize;
    for (scanned, entry) in builder.build().enumerate() {
        check_cancel(cancel)?;
        if scanned >= 100_000 {
            return Err("find exceeds 100000-entry scan limit; narrow the search path".into());
        }
        let Ok(entry) = entry else { continue; };
        if entry.depth() == 0 {
            continue;
        }
        let candidate = if full_path {
            entry.path().as_os_str()
        } else {
            entry.file_name()
        };
        let Some(candidate) = candidate.to_str() else { continue; };
        if !matcher.is_match(candidate.as_bytes()) {
            continue;
        }
        let Some(relative) = entry
            .path()
            .strip_prefix(&root)?
            .to_str() else { continue; };
        let relative = relative.to_owned();
        let relative = if entry.file_type().is_some_and(|kind| kind.is_dir()) {
            relative + "/"
        } else {
            relative
        };
        bytes += relative.len();
        if bytes > 8 * 1024 * 1024 {
            return Err("find matches exceed 8 MiB; narrow the pattern".into());
        }
        results.push(relative);
    }
    check_cancel(cancel)?;
    results.sort();
    let limited = results.len() > limit;
    results.truncate(limit);
    if results.is_empty() {
        return Ok(("No files found matching pattern".into(), Value::Null));
    }
    let (mut output, truncation) = super::truncate::head_bytes(&results.join("\n"));
    let mut details = json!({});
    let mut notices = Vec::new();
    if limited {
        details["resultLimitReached"] = json!(limit);
        notices.push(format!(
            "{limit} results limit reached. Use limit={} for more, or refine pattern",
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

fn check_cancel(cancel: &watch::Receiver<bool>) -> Result<()> {
    if *cancel.borrow() {
        Err("tool execution aborted".into())
    } else {
        Ok(())
    }
}
