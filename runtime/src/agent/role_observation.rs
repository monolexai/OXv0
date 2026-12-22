use crate::{resources::roles::AcceptedRole, session::tree::Session};
use ox_protocol::canonical::{agents::Limits, journal::{Event, Record}};
use serde::Deserialize;
use serde_json::{json, Value};
use std::io::{Read, Seek, SeekFrom};

const MAX_BYTES: u64 = 256 * 1024;
const MAX_RECORDS: usize = 1024;

#[derive(Deserialize)]
struct Applied {
    role: AcceptedRole,
    attempt_id: String,
    accepted_limits: Limits,
    applied_limits: Limits,
}

pub(super) fn observe(parent: &Session, child: &str, attempt: &str, admission: &Value) -> Option<Value> {
    let parent_id = parent.header["id"].as_str()?;
    let native = parent.agent_state().children.get(child)?;
    if native.attempt_id != attempt || admission["child_id"] != child || admission["request_id"] != native.request_id {
        return None;
    }
    let path = super::subagents::child_path(parent, child);
    let mut file = std::fs::File::open(&path).ok()?;
    let len = file.metadata().ok()?.len();
    let start = len.saturating_sub(MAX_BYTES);
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut bytes = Vec::new();
    file.take(len-start).read_to_end(&mut bytes).ok()?;
    if bytes.len() as u64 != len-start || bytes.last() != Some(&b'\n') { return None; }
    let begin = if start > 0 { bytes.iter().position(|byte| *byte == b'\n')? + 1 } else { 0 };
    let mut frontier = None;
    let mut executor = false;
    for line in bytes[begin..].split_inclusive(|byte| *byte == b'\n').rev().take(MAX_RECORDS) {
        let record = Record::from_line(line).ok()?;
        if record.session_id != child { return None; }
        if frontier.is_none() { frontier = Some((record.sequence, record.digest.clone())); }
        match &record.body {
            Event::Lifecycle { name, payload } if name == "agent_executor" => {
                if executor || payload["attempt_id"] != attempt { return None; }
                executor = true;
            }
            Event::StateRecorded { name, value } if name == "role_applied" => {
                if !executor { return None; }
                let applied: Applied = serde_json::from_value(value.clone()).ok()?;
                if applied.attempt_id != attempt { return None; }
                let limits = &applied.applied_limits;
                let (sequence, digest) = frontier?;
                return Some(json!({"schema":"ox.role-applied-observation.v1","parent_id":parent_id,"child_id":child,
                    "attempt_id":attempt,"role":applied.role,"accepted_limits":applied.accepted_limits,"applied_limits":limits,
                    "source":{"journal":path,"record_sequence":record.sequence,"record_digest":record.digest,
                        "frontier_sequence":sequence,"frontier_digest":digest,"journal_bytes":len,"scope":"256KiB/1024 records"}}));
            }
            _ => {}
        }
    }
    None
}

