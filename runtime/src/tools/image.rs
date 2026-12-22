use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use std::{fs::OpenOptions, io::Read, path::Path};
use tokio::sync::watch;

pub fn read(args: &Value, cwd: &Path, cancel: &watch::Receiver<bool>) -> crate::Result<Option<Value>> {
    let input = args["path"].as_str().filter(|path| !path.is_empty()).ok_or("file path required")?;
    let path = super::paths::resolve_read(input, cwd)?;
    if *cancel.borrow() { return Err("tool cancelled".into()); }
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)] {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let mut file = options.open(&path)?;
    if !file.metadata()?.is_file() { return Err("file tool requires a regular file".into()); }
    let mut bytes = Vec::new();
    Read::by_ref(&mut file).take(12).read_to_end(&mut bytes)?;
    let mime = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") { "image/png" }
        else if bytes.starts_with(b"\xff\xd8\xff") { "image/jpeg" }
        else if bytes.starts_with(b"GIF87a") || bytes.starts_with(b"GIF89a") { "image/gif" }
        else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") { "image/webp" }
        else { return Ok(None); };
    file.read_to_end(&mut bytes)?;
    if *cancel.borrow() { return Err("tool cancelled".into()); }
    let image = json!({"type":"image","mimeType":mime,"data":STANDARD.encode(bytes)});
    Ok(Some(image))
}
