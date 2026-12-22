use super::tree::Session;
use crate::Result;
use serde_json::Value;
use std::{io::Write, path::Path};

pub fn export(session: &Session, path: &Path) -> Result<Value> {
    super::export::write(session, path, |file| {
        file.write_all(b"<!doctype html><html lang=\"en\"><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width, initial-scale=1\"><meta http-equiv=\"Content-Security-Policy\" content=\"default-src 'none'; style-src 'unsafe-inline'\"><title>Session</title><style>body{max-width:76ch;margin:3rem auto;padding:0 1rem;font:16px/1.6 system-ui;color:#222}article{border-top:1px solid #ddd;padding:1rem 0}pre{white-space:pre-wrap;overflow-wrap:anywhere}h2{font-size:1rem}</style><body><h1>")?;
        escaped(file, super::naming::name(session).unwrap_or("Session"))?;
        file.write_all(b"</h1>")?;
        for entry in session.active_entries() {
            if entry["type"] == "message" {
                let message = &entry["message"];
                file.write_all(b"<article><h2>")?;
                escaped(file, message["role"].as_str().unwrap_or("message"))?;
                file.write_all(b"</h2><pre>")?;
                if message["role"] == "bashExecution" {
                    escaped(file, message["command"].as_str().unwrap_or(""))?;
                    file.write_all(b"\n\n")?;
                    escaped(file, message["output"].as_str().unwrap_or(""))?;
                } else if let Some(text) = message["content"].as_str() {
                    escaped(file, text)?;
                } else if let Some(blocks) = message["content"].as_array() {
                    for block in blocks {
                        match block["type"].as_str() {
                            Some("text") => escaped(file, block["text"].as_str().unwrap_or(""))?,
                            Some("thinking") => escaped(file, block["thinking"].as_str().unwrap_or(""))?,
                            Some("image") => file.write_all(b"[image attachment]")?,
                            Some("toolCall") => {
                                escaped(file, block["name"].as_str().unwrap_or("tool"))?;
                                file.write_all(b" ")?;
                                escaped(file, &block["arguments"].to_string())?;
                            }
                            _ => file.write_all(b"[content block]")?,
                        }
                        file.write_all(b"\n")?;
                    }
                }
                file.write_all(b"</pre></article>")?;
            } else if matches!(entry["type"].as_str(), Some("compaction" | "branch_summary" | "handoff")) {
                file.write_all(b"<article><h2>Summary</h2><pre>")?;
                escaped(file, entry["summary"].as_str().unwrap_or(""))?;
                file.write_all(b"</pre></article>")?;
            }
        }
        file.write_all(b"</body></html>")?;
        Ok(())
    })
}

fn escaped(out: &mut impl Write, text: &str) -> std::io::Result<()> {
    for part in text.split_inclusive(['&', '<', '>', '"', '\'']) {
        let (body, entity) = match part.as_bytes().last() {
            Some(b'&') => (&part[..part.len()-1], "&amp;"),
            Some(b'<') => (&part[..part.len()-1], "&lt;"),
            Some(b'>') => (&part[..part.len()-1], "&gt;"),
            Some(b'"') => (&part[..part.len()-1], "&quot;"),
            Some(b'\'') => (&part[..part.len()-1], "&#39;"),
            _ => (part, ""),
        };
        out.write_all(body.as_bytes())?;
        out.write_all(entity.as_bytes())?;
    }
    Ok(())
}
