use serde_json::Value;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};

async fn header_line<R: AsyncBufRead + Unpin>(reader: &mut R) -> crate::Result<Vec<u8>> {
    let mut line = Vec::new();
    reader.read_until(b'\n', &mut line).await?;
    if !line.ends_with(b"\r\n") || !line.is_ascii() { return Err("LSP header must be ASCII with CRLF".into()); }
    Ok(line)
}

pub(super) async fn read<R: AsyncBufRead + Unpin>(reader: &mut R) -> crate::Result<Value> {
    let mut length = None;
    loop {
        let line = header_line(reader).await?;
        if line == b"\r\n" { break; }
        let line = std::str::from_utf8(&line[..line.len() - 2])?;
        let (key, value) = line.split_once(':').ok_or("LSP header requires a field separator")?;
        if key.trim().eq_ignore_ascii_case("Content-Length") {
            if length.is_some() { return Err("LSP duplicate Content-Length".into()); }
            let value = value.trim();
            if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) { return Err("LSP invalid Content-Length".into()); }
            let value: usize = value.parse()?;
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
    let length: usize = length.ok_or("LSP missing Content-Length")?;
    let mut body = Vec::new();
    reader.take(length as u64).read_to_end(&mut body).await?;
    let message: Value = serde_json::from_slice(&body)?;
    if !message.is_object() { return Err("LSP requires a JSON-RPC 2.0 object".into()); }
    Ok(message)
}

pub(super) async fn write<W: AsyncWrite + Unpin>(writer: &mut W, message: &Value) -> crate::Result<()> {
    let body = serde_json::to_vec(message)?;
    writer.write_all(format!("Content-Length: {}\r\n\r\n", body.len()).as_bytes()).await?;
    writer.write_all(&body).await?;
    writer.flush().await?;
    Ok(())
}

