use crate::Result;
use grep_regex::RegexMatcherBuilder;
use grep_searcher::{sinks, BinaryDetection, SearcherBuilder};
use serde_json::Value;
use std::{
    fs::{File, OpenOptions},
    io::Read,
    path::{Path, PathBuf},
};
use tokio::sync::watch;

pub fn execute(
    args: &Value,
    cwd: &Path,
    cancel: &watch::Receiver<bool>,
) -> Result<(String, Value)> {
    let pattern = args["pattern"]
        .as_str()
        .ok_or("grep pattern must be a string")?;
    let directory = match args.get("path") {
        None => ".",
        Some(value) => value.as_str().ok_or("grep path must be a string")?,
    };
    let root = super::paths::resolve(if directory.is_empty() { "." } else { directory }, cwd)?;
    let context = number(args, "context", 0)?;
    let limit = number(args, "limit", 100)?;
    if limit == 0 {
        return Err("grep limit must be positive".into());
    }
    let matcher = RegexMatcherBuilder::new()
        .case_insensitive(boolean(args, "ignoreCase")?)
        .fixed_strings(boolean(args, "literal")?)
        .multi_line(true)
        .line_terminator(Some(b'\n'))
        .size_limit(8 * 1024 * 1024)
        .build(pattern)?;
    check_cancel(cancel)?;
    let directory = std::fs::metadata(&root)?.is_dir();
    let files = candidates(&root, cwd, args, directory, cancel)?;
    let detection = if directory {
        BinaryDetection::quit(0)
    } else {
        BinaryDetection::convert(0)
    };
    let mut searcher = SearcherBuilder::new()
        .line_number(true)
        .binary_detection(detection)
        .build();
    let mut output = super::grep_output::Output::default();
    let mut count = 0;
    for path in files {
        check_cancel(cancel)?;
        let file = match open_file(&path) {
            Ok(file) => file,
            Err(_) if directory => continue,
            Err(error) => return Err(error),
        };
        let mut hits = Vec::new();
        let searched = searcher.search_reader(
            &matcher,
            CancelReader { file, cancel },
            sinks::Bytes(|number, line| {
                if *cancel.borrow() {
                    return Err(std::io::Error::other("tool execution aborted"));
                }
                hits.push((number as usize, String::from_utf8_lossy(line).into_owned()));
                Ok(count + hits.len() < limit)
            }),
        );
        check_cancel(cancel)?;
        let bytes = match searched.and_then(|()| if context > 0 && !hits.is_empty() { std::fs::read(&path) } else { Ok(Vec::new()) }) {
            Ok(bytes) => bytes,
            Err(_) if directory => continue,
            Err(error) => return Err(error.into()),
        };
        let relative = if directory {
            path.strip_prefix(&root)?
        } else {
            &path
        };
        let name = match relative.to_str().ok_or("grep filename is not UTF-8") {
            Ok(name) => name,
            Err(_) if directory => continue,
            Err(error) => return Err(error.into()),
        };
        let name = if !directory || name.starts_with("..") {
            path.file_name()
                .and_then(|name| name.to_str())
                .ok_or("invalid grep filename")?
        } else {
            name
        };
        output.matches(&name.replace('\\', "/"), &bytes, &hits, context);
        count += hits.len();
        if count >= limit {
            break;
        }
    }
    Ok(output.finish(count, limit))
}

fn candidates(
    root: &Path,
    cwd: &Path,
    args: &Value,
    directory: bool,
    cancel: &watch::Receiver<bool>,
) -> Result<Vec<PathBuf>> {
    let mut builder = ignore::WalkBuilder::new(root);
    builder.hidden(false).follow_links(false);
    if let Some(glob) = args.get("glob") {
        let glob = glob.as_str().ok_or("grep glob must be a string")?;
        if !glob.is_empty() {
            let mut overrides = ignore::overrides::OverrideBuilder::new(cwd);
            overrides.add(glob)?;
            builder.overrides(overrides.build()?);
        }
    }
    if !directory {
        return Ok(vec![root.to_owned()]);
    }
    let mut files = Vec::new();
    for entry in builder.build() {
        check_cancel(cancel)?;
        let Ok(entry) = entry else { continue; };
        if !entry.file_type().is_some_and(|kind| kind.is_file()) {
            continue;
        }
        files.push(entry.into_path());
    }
    files.sort();
    Ok(files)
}

fn open_file(path: &Path) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err("grep requires regular files".into());
    }
    Ok(file)
}

fn number(args: &Value, key: &str, default: usize) -> Result<usize> {
    match args.get(key) {
        None => Ok(default),
        Some(value) => value
            .as_u64()
            .map(|n| n as usize)
            .ok_or_else(|| format!("grep {key} must be a non-negative integer").into()),
    }
}
fn boolean(args: &Value, key: &str) -> Result<bool> {
    match args.get(key) {
        None => Ok(false),
        Some(value) => value
            .as_bool()
            .ok_or_else(|| format!("grep {key} must be boolean").into()),
    }
}
fn check_cancel(cancel: &watch::Receiver<bool>) -> Result<()> {
    if *cancel.borrow() {
        Err("tool execution aborted".into())
    } else {
        Ok(())
    }
}

struct CancelReader<'a> {
    file: File,
    cancel: &'a watch::Receiver<bool>,
}

impl Read for CancelReader<'_> {
    fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
        if *self.cancel.borrow() {
            return Err(std::io::Error::other("tool execution aborted"));
        }
        self.file.read(output)
    }
}

