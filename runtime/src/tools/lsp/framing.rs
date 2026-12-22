use serde_json::Value;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub(super) const MAX_MESSAGE: usize = 2 * 1024 * 1024;
const MAX_HEADERS: usize = 8192;

async fn header_line<R: AsyncBufRead + Unpin>(reader: &mut R, remaining: usize) -> crate::Result<Vec<u8>> {
    let mut line = Vec::new();
    loop {
        let (count, complete) = {
            let available = reader.fill_buf().await?;
            if available.is_empty() { return Err("LSP header ended before its terminator".into()); }
            let count = available.iter().position(|byte| *byte == b'\n').map_or(available.len(), |index| index + 1);
            if count > remaining.saturating_sub(line.len()) { return Err("LSP header exceeds 8 KiB".into()); }
            line.extend_from_slice(&available[..count]);
            (count, available[count - 1] == b'\n')
        };
        reader.consume(count);
        if complete {
            if !line.ends_with(b"\r\n") || !line.is_ascii() { return Err("LSP header must be ASCII with CRLF".into()); }
            return Ok(line);
        }
    }
}

pub(super) async fn read<R: AsyncBufRead + Unpin>(reader: &mut R) -> crate::Result<Value> {
    let mut length = None;
    let mut used = 0;
    let mut ended = false;
    for _ in 0..32 {
        let line = header_line(reader, MAX_HEADERS - used).await?;
        used += line.len();
        if line == b"\r\n" { ended = true; break; }
        let line = std::str::from_utf8(&line[..line.len() - 2])?;
        let (key, value) = line.split_once(':').ok_or("LSP header requires a field separator")?;
        if key.trim().eq_ignore_ascii_case("Content-Length") {
            if length.is_some() { return Err("LSP duplicate Content-Length".into()); }
            let value = value.trim();
            if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) { return Err("LSP invalid Content-Length".into()); }
            let value: usize = value.parse()?;
            if value == 0 || value > MAX_MESSAGE { return Err("LSP message exceeds its byte bound".into()); }
            length = Some(value);
        } else if key.trim().eq_ignore_ascii_case("Content-Type") {
            for parameter in value.split(';').skip(1) {
                if let Some((key, value)) = parameter.trim().split_once('=') {
                    if key.trim().eq_ignore_ascii_case("charset") && !matches!(value.trim().to_ascii_lowercase().as_str(), "utf-8" | "utf8") {
                        return Err("LSP supports only UTF-8 messages".into());
                    }
                }
            }
        }
    }
    if !ended { return Err("LSP header count exceeds its bound".into()); }
    let mut body = vec![0; length.ok_or("LSP missing Content-Length")?];
    reader.read_exact(&mut body).await?;
    let message: Value = serde_json::from_slice(&body)?;
    if !message.is_object() { return Err("LSP requires a JSON-RPC 2.0 object".into()); }
    Ok(message)
}

pub(super) async fn write<W: AsyncWrite + Unpin>(writer: &mut W, message: &Value) -> crate::Result<()> {
    let body = serde_json::to_vec(message)?;
    if body.len() > MAX_MESSAGE { return Err("outgoing LSP message exceeds its byte bound".into()); }
    writer.write_all(format!("Content-Length: {}\r\n\r\n", body.len()).as_bytes()).await?;
    writer.write_all(&body).await?;
    writer.flush().await?;
    Ok(())
}

