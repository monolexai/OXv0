use crate::{agent::identity::Expected, agent::types::EngineCommand, session::tree::Session};
use ox_protocol::canonical::journal::Record;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{io::BufRead, path::PathBuf, sync::{Arc, OnceLock}};
use tokio::sync::{mpsc, oneshot, Semaphore};

pub(crate) const PAGE_ITEMS: usize = 128;
pub(crate) const PAGE_BYTES: usize = 128 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Cursor {
    pub session_id: String,
    pub sequence: u64,
    pub digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub byte_offset: Option<u64>,
}

impl Cursor {
    pub(crate) fn from_packet(bytes: &[u8]) -> Option<Self> {
        Self::from_record(bytes.strip_suffix(b"\n").unwrap_or(bytes).rsplit(|byte| *byte == b'\n').next()?)
    }
    pub(crate) fn first_in_packet(bytes: &[u8], session: &str) -> Option<Self> {
        bytes.split(|byte| *byte == b'\n').filter_map(Self::from_record).find(|cursor| cursor.session_id == session)
    }
    pub(crate) fn unread<'a>(bytes: &'a [u8], after: &Self) -> std::borrow::Cow<'a, [u8]> {
        let read = |line: &[u8]| Self::from_record(line)
            .is_some_and(|cursor| cursor.session_id == after.session_id && cursor.sequence <= after.sequence);
        if !bytes.split_inclusive(|byte| *byte == b'\n').any(read) {
            return std::borrow::Cow::Borrowed(bytes);
        }
        std::borrow::Cow::Owned(bytes.split_inclusive(|byte| *byte == b'\n').filter(|line| !read(line)).flatten().copied().collect())
    }
    fn from_record(bytes: &[u8]) -> Option<Self> {
        #[derive(Deserialize)]
        struct Header { schema: String, session_id: String, sequence: u64, digest: String }
        let header: Header = serde_json::from_slice(bytes).ok()?;
        (header.schema == ox_protocol::canonical::journal::SCHEMA).then_some(Self {
            session_id: header.session_id, sequence: header.sequence, digest: header.digest, byte_offset: None,
        })
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Target {
    pub expected: Expected,
    pub path: PathBuf,
    pub frontier: Cursor,
    pub length: u64,
}

impl Target {
    pub(crate) fn capture(session: &Session, expected: Expected) -> Result<Self, String> {
        let frontier = serde_json::from_value(session.canonical_frontier()
            .ok_or("canonical snapshot unavailable")?).map_err(|error| error.to_string())?;
        let length = std::fs::metadata(&session.path).map_err(|error| error.to_string())?.len();
        Ok(Self { expected, path: session.path.clone(), frontier, length })
    }
}

pub(crate) async fn capture(commands: &mpsc::Sender<EngineCommand>, expected: Expected) -> Result<Target, String> {
    let (reply, received) = oneshot::channel();
    commands.send(EngineCommand::GetCanonicalTarget { expected, reply }).await
        .map_err(|_| "observation_capacity".to_owned())?;
    received.await.map_err(|_| "engine_closed".to_owned())?
}

pub(crate) async fn read(target: Target, after: Option<Cursor>, through: Option<Cursor>, limit: usize) -> Result<Value, String> {
    static READERS: OnceLock<Arc<Semaphore>> = OnceLock::new();
    let permit = READERS.get_or_init(|| Arc::new(Semaphore::new(4))).clone()
        .acquire_owned().await.map_err(|_| "catchup_capacity".to_owned())?;
    let task = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        read_page(target, after, through, limit)
    });
    task.await.map_err(|error| error.to_string())?
}

fn read_page(target: Target, after: Option<Cursor>, through: Option<Cursor>, limit: usize) -> Result<Value, String> {
    use std::io::{Read, Seek, SeekFrom};
    let limit = limit.clamp(1, PAGE_ITEMS);
    let through = through.unwrap_or_else(|| target.frontier.clone());
    if through.session_id != target.expected.session_id || through.sequence > target.frontier.sequence
        || (through.sequence == target.frontier.sequence && through.digest != target.frontier.digest) {
        return Err("stale_canonical_cursor".into());
    }
    if let Some(after) = &after {
        if after.session_id != through.session_id || after.sequence > through.sequence
            || (after.sequence == through.sequence && after.digest != through.digest) {
            return Err("stale_canonical_cursor".into());
        }
        if after.sequence == target.frontier.sequence && after.digest == target.frontier.digest {
            return Ok(json!({"target":target.expected,"frontier":through,"nextCursor":after,
                "records":[],"complete":true,"bytes":0}));
        }
    }
    let mut file = std::fs::File::open(&target.path).map_err(|error| format!("canonical_unavailable: {error}"))?;
    let offset = after.as_ref().filter(|cursor| cursor.sequence != through.sequence)
        .and_then(|cursor| cursor.byte_offset).unwrap_or(0);
    if offset > target.length { return Err("stale_canonical_offset".into()); }
    file.seek(SeekFrom::Start(offset)).map_err(|error| error.to_string())?;
    let mut input = std::io::BufReader::new(file.take(target.length - offset));
    let mut offset = offset;
    let mut found_after = after.is_none() || offset > 0;
    let mut records = Vec::new();
    let mut bytes = 0;
    let mut next = after.clone();
    let mut complete = false;
    loop {
        let mut line = Vec::new();
        loop {
            let available = input.fill_buf().map_err(|error| error.to_string())?;
            if available.is_empty() { break; }
            let end = available.iter().position(|byte| *byte == b'\n');
            let count = end.map_or(available.len(), |index| index + 1);
            line.extend_from_slice(&available[..count]); input.consume(count); offset += count as u64;
            if end.is_some() { break; }
        }
        if line.is_empty() { complete = true; break; }
        let Ok(record) = Record::from_line(&line) else { continue };
        if record.session_id != through.session_id { continue; }
        let cursor = Cursor { session_id:record.session_id.clone(), sequence:record.sequence,
            digest:record.digest.clone(), byte_offset:Some(offset) };
        if !found_after {
            let requested = after.as_ref().expect("nonempty cursor");
            if cursor.sequence < requested.sequence { continue; }
            found_after = true;
            if cursor.sequence == requested.sequence {
                if cursor.digest != requested.digest { return Err("stale_canonical_cursor".into()); }
                next = Some(cursor.clone());
                if cursor.sequence == through.sequence {
                    return Ok(json!({"target":target.expected,"frontier":through,"nextCursor":cursor,
                        "records":[],"complete":true,"bytes":0}));
                }
                continue;
            }
        }
        if record.sequence > through.sequence { complete = true; break; }
        if records.len() == limit || (!records.is_empty() && bytes + line.len() > PAGE_BYTES) { break; }
        bytes += line.len();
        records.push(serde_json::to_value(record).map_err(|error| error.to_string())?);
        next = Some(cursor.clone());
        if cursor.sequence == through.sequence { complete = true; break; }
    }
    Ok(json!({"target":target.expected,"frontier":through,"nextCursor":next,
        "records":records,"complete":complete,"bytes":bytes}))
}
