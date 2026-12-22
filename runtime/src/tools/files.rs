use crate::Result;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Read, Seek, SeekFrom, Write},
    path::Path,
};
use tokio::sync::watch;

pub fn execute(
    name: &str,
    args: &Value,
    cwd: &Path,
    cancel: &watch::Receiver<bool>,
) -> Result<(String, Value)> {
    let input = args["path"]
        .as_str()
        .filter(|p| !p.is_empty())
        .ok_or("file path required")?;
    let path = if name == "read" { super::paths::resolve_read(input, cwd)? }
        else { super::paths::resolve(input, cwd)? };
    if *cancel.borrow() {
        return Err("tool execution aborted".into());
    }
    match std::fs::metadata(&path) {
        Ok(metadata) if !metadata.is_file() => {
            return Err("file tool requires a regular file".into())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound && name == "write" => {}
        Err(error) => return Err(error.into()),
        _ => {}
    }
    match name {
        "read" => read(&path, args),
        "write" => write(&path, args, cwd, cancel),
        "edit" => edit(&path, args, cwd, cancel),
        _ => Err("unknown file tool".into()),
    }
}

fn contents(file: &mut File) -> Result<Vec<u8>> {
    if !file.metadata()?.is_file() {
        return Err("file tool requires a regular file".into());
    }
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn read(path: &Path, args: &Value) -> Result<(String, Value)> {
    let number = |key: &str, default: usize| -> Result<usize> {
        match args.get(key) {
            None | Some(Value::Null) => Ok(default),
            Some(value) => value
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .filter(|n| *n > 0)
                .ok_or_else(|| format!("{key} must be a positive integer").into()),
        }
    };
    let start = number("offset", 1)? - 1;
    let limit = number("limit", 2000)?.min(2000);
    let mut source = BufReader::new(File::open(path)?);
    let mut line = Vec::new();
    let mut total = 0;
    let mut output = String::new();
    let mut count = 0;
    let mut open = true;
    loop {
        line.clear();
        source.read_until(b'\n', &mut line)?;
        let ended = line.last() == Some(&b'\n');
        let text = std::str::from_utf8(&line[..line.len() - usize::from(ended)])
            .map_err(|_| "file is not UTF-8 text")?;
        if total >= start && open {
            open = count < limit && output.len() + text.len() + usize::from(count > 0) <= 50 * 1024;
            if open {
                if count > 0 {
                    output.push('\n');
                }
                output.push_str(text);
                count += 1;
            }
        }
        total += 1;
        if !ended {
            break;
        }
    }
    if start >= total {
        return Err(format!(
            "Offset {} is beyond end of file ({total} lines total)",
            start + 1
        )
        .into());
    }
    if count == 0 {
        return Err(format!(
            "Line {} exceeds 50 KiB output limit; use bash for a byte range",
            start + 1
        )
        .into());
    }
    let truncated = start + count < total;
    if truncated {
        output.push_str(&format!(
            "\n\n[Showing lines {}-{} of {total}. Use offset={} to continue.]",
            start + 1,
            start + count,
            start + count + 1
        ));
    }
    Ok((
        output,
        json!({"totalLines":total,"outputLines":count,"truncated":truncated}),
    ))
}

fn write(path: &Path, args: &Value, cwd: &Path, cancel: &watch::Receiver<bool>) -> Result<(String, Value)> {
    let content = args["content"]
        .as_str()
        .ok_or("write content must be a string")?;
    if *cancel.borrow() {
        return Err("tool execution aborted".into());
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let created = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .truncate(false)
        .open(path);
    let (mut file, existed, original) = match created {
        Ok(file) => (file, false, None),
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
            let mut file = OpenOptions::new()
                .read(true)
                .write(true)
                .truncate(false)
                .open(path)?;
            if !file.metadata()?.is_file() {
                return Err("write requires a regular file".into());
            }
            file.try_lock()?;
            let original = contents(&mut file)?;
            (file, true, Some(original))
        }
        Err(error) => return Err(error.into()),
    };
    if !existed {
        file.try_lock()?;
    }
    let checkpoint = crate::safety::checkpoint::prepare(cwd, args, path, original.as_deref(), content.as_bytes());
    replace(&mut file, content, cancel)?;
    let unsaved = checkpoint.complete(&file);
    let file_change = if !existed {
        ox_file_change::added(path, &args["path"], content)
    } else if let Some(Ok(original)) = original.map(String::from_utf8) {
        ox_file_change::updated(path, args["path"].as_str(), &original, content)
    } else {
        ox_file_change::omitted(path, args["path"].as_str(), ox_file_change::PRIOR_UNREADABLE)
    };
    Ok((
        format!(
            "Successfully wrote {} bytes to {}{}",
            content.len(),
            path.display(),
            unsaved_note(unsaved)
        ),
        json!({"bytes":content.len(),"fileChange":file_change,
            "committedFile":committed_file(path, content)?}),
    ))
}

fn edit(path: &Path, args: &Value, cwd: &Path, cancel: &watch::Receiver<bool>) -> Result<(String, Value)> {
    let mut file = OpenOptions::new().read(true).write(true).open(path)?;
    file.try_lock()?;
    let original = String::from_utf8(contents(&mut file)?).map_err(|_| "file is not UTF-8 text")?;
    let bom = original.starts_with('\u{feff}');
    let text = original.strip_prefix('\u{feff}').unwrap_or(&original);
    let crlf = text
        .find('\n')
        .is_some_and(|index| index > 0 && text.as_bytes()[index - 1] == b'\r');
    let source = super::edit_match::lf(text);
    let legacy;
    let edits = if let Some(edits) = args["edits"].as_array() {
        edits
    } else {
        legacy = vec![json!({"oldText":args["oldText"],"newText":args["newText"]})];
        &legacy
    };
    let edited = super::edit_match::apply(&source, edits, cancel)?;
    let mut details = ox_file_change::edited(path, &args["path"], &source, &edited.text, edits.len(), edited.fuzzy)?;
    let mut restored = if crlf {
        edited.text.replace('\n', "\r\n")
    } else {
        edited.text
    };
    if bom {
        restored.insert(0, '\u{feff}');
    }
    let checkpoint = crate::safety::checkpoint::prepare(cwd, args, path, Some(original.as_bytes()), restored.as_bytes());
    replace(&mut file, &restored, cancel)?;
    let unsaved = checkpoint.complete(&file);
    details["committedFile"] = committed_file(path, &restored)?;
    Ok((
        format!("Successfully replaced text in {}{}", path.display(), unsaved_note(unsaved)),
        details,
    ))
}

fn unsaved_note(reason: Option<String>) -> String {
    reason.map_or_else(String::new, |reason| format!("; rewind will not restore this file: {reason}"))
}

fn committed_file(path: &Path, text: &str) -> Result<Value> {
    Ok(json!({"path":std::fs::canonicalize(path)?,"bytes":text.len(),
        "sha256":format!("{:x}", Sha256::digest(text.as_bytes()))}))
}

fn replace(file: &mut File, text: &str, cancel: &watch::Receiver<bool>) -> Result<()> {
    if *cancel.borrow() {
        return Err("tool execution aborted".into());
    }
    file.seek(SeekFrom::Start(0))?;
    file.write_all(text.as_bytes())?;
    file.set_len(text.len() as u64)?;
    file.sync_data()?;
    Ok(())
}

