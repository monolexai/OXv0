use ox_protocol::canonical::{self, journal::{Event, Record, State}, types::Runtime};
use crate::Result;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub struct Session {
    file: File,
    pub path: PathBuf,
    pub header: Value,
    pub(crate) fork_prompt_basis: Option<Value>,
    pub(crate) last_cache_route: Option<ox_ai::prompt_cache::InheritedCacheRoute>,
    pub(crate) previous_side: Option<(String, bool)>,
    entries: Vec<Value>,
    management_title_index: Option<usize>,
    unresolved_custody: std::collections::BTreeSet<(String, String)>,
    index: HashMap<String, usize>,
    leaf: Option<String>,
    writable: bool,
    grouping_records: bool,
    pub(super) canonical: State,
    pub(super) pending_records: std::collections::VecDeque<Vec<u8>>,
    backlog: std::collections::VecDeque<Vec<u8>>,
    save_error: Option<String>,
    pub(super) streaming_message: Option<String>,
    pub(super) output_turn: Option<super::canonical::OutputTurn>,
}

impl Session {

    #[cfg(unix)]
    pub(crate) fn model_control_source(&self, cwd:&Path)->Result<Value> {
        crate::tui_bridge::delegated_models::source_proof(&self.file,&self.path,cwd,
            self.header["id"].as_str().ok_or("session identity missing")?)
    }
    pub(crate) fn has_unresolved_custody(&self) -> bool { !self.unresolved_custody.is_empty() }
    pub(crate) fn unresolved_custody(&self) -> &std::collections::BTreeSet<(String, String)> { &self.unresolved_custody }
    pub(crate) fn management_title(&self) -> Option<&str> {
        self.entries.get(self.management_title_index?)?["name"].as_str().map(str::trim).filter(|name| !name.is_empty())
    }
    pub(crate) fn management_revision(&self) -> Option<u64> {
        self.file.metadata().ok().map(|metadata| metadata.len())
    }

    pub(crate) fn management_recent_entries(&self, limit: usize) -> Vec<&Value> {
        let mut recent = Vec::with_capacity(limit.min(256));
        let mut cursor = self.leaf.as_deref();
        while let Some(id) = cursor {
            if recent.len() >= limit.min(256) { break; }
            let Some(index) = self.index.get(id) else { break; };
            let entry = &self.entries[*index];
            recent.push(entry);
            cursor = entry["parentId"].as_str();
        }
        recent
    }

    pub fn create(path: &Path, cwd: &Path) -> Result<Self> {
        Self::create_with_parent(path,cwd,None,None,None,None)
    }

    pub fn create_linked(path: &Path, cwd: &Path, parent_path: &str) -> Result<Self> {
        Self::create_with_parent(path,cwd,None,None,Some(parent_path),None)
    }

    pub fn create_child(path: &Path, cwd: &Path, parent: &Session) -> Result<Self> {
        Self::create_with_parent(path,cwd,Some(parent),None,None,None)
    }

    pub fn create_child_address(path:&Path,cwd:&Path,parent:&Session,address:&str)->Result<Self>{
        Self::create_child_address_with_cache(path,cwd,parent,address,None)
    }

    pub(crate) fn create_child_address_with_cache(path:&Path,cwd:&Path,parent:&Session,address:&str,
        cache:Option<(ox_ai::prompt_cache::InheritedCacheRoute,Value)>)->Result<Self> {
        Self::create_with_parent(path,cwd,Some(parent),Some(address),None,cache)
    }

    fn create_with_parent(path: &Path, cwd: &Path, parent_session: Option<&Session>, address:Option<&str>, lineage_parent:Option<&str>,
        cache:Option<(ox_ai::prompt_cache::InheritedCacheRoute,Value)>) -> Result<Self> {
        let absolute_path = std::path::absolute(path)?;
        let path = absolute_path.as_path();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(path)?;
        super::writer_lease::try_lock(&file)?;
        let mut header = json!({"type":"session", "version":3, "runtime":"ox",
            "id":session_id(path),
            "timestamp":chrono::Utc::now().to_rfc3339(), "cwd":cwd});
        if let Some(parent)=parent_session {
            header["agentParent"]=parent.header["id"].clone();
            header["parentSessionId"]=parent.header["id"].clone();
            header["parentRuntime"]=json!("ox");
            header["parentSession"]=json!(parent.path);
        }
        if let Some(parent)=lineage_parent {header["parentSession"]=json!(parent);}
        if let Some(address)=address{header["agentAddress"]=json!(address);}
        else if parent_session.is_none(){header["agentAddress"]=header["id"].clone();}
        let fork_prompt_basis=cache.map(|(route,basis)| {
            ox_ai::prompt_cache::InheritedCacheRoute::write_header(&mut header,Some(&route));
            basis
        });
        let mut session = Self {
            file,
            path: path.to_owned(),
            header,
            fork_prompt_basis,
            last_cache_route: None,
            previous_side: None,
            entries: vec![],
            management_title_index: None,
            unresolved_custody: Default::default(),
            index: HashMap::new(),
            leaf: None,
            writable: true,
            grouping_records: false,
            canonical: State::default(), pending_records: Default::default(), streaming_message: None,
            output_turn: None,
            backlog: Default::default(), save_error: None,
        };
        session.write_record(&session.header.clone())?;
        if let Some(basis)=session.fork_prompt_basis.clone() {session.record_execution("fork_prompt_basis",basis)?;}
        session.pending_records.push_back(Vec::new());
        #[cfg(unix)]
        if let Some(parent) = path.parent() {
            File::open(parent)?.sync_all()?;
        }
        Ok(session)
    }

    pub fn open(path: &Path) -> Result<Self> {
        Self::load(path, true)
    }

    pub fn read_snapshot(path: &Path) -> Result<Self> {
        Self::load(path, false)
    }

    fn load(path: &Path, writable: bool) -> Result<Self> {
        let absolute_path = std::path::absolute(path)?;
        let path = absolute_path.as_path();
        let mut file = OpenOptions::new().read(true).write(writable).open(path)?;
        #[cfg(windows)]
        super::writer_lease::check_len(file.metadata()?.len())?;
        if writable {
            super::writer_lease::try_lock(&file)?;
        }
        let (mut rows, committed, tail) = read_records(&mut file)?;
        let native = rows.first().is_some_and(|row| row["schema"] == canonical::journal::SCHEMA);
        let mut canonical_state = State::default();
        let mut canonical_lines = std::collections::VecDeque::new();
        let mut recorded_head=None;
        let mut fork_prompt_basis=None;
        let mut last_cache_route=None;
        let mut previous_side: Option<(String, bool)> = None;
        let mut side_ids = std::collections::HashSet::new();
        let mut unresolved_custody = Default::default();
        let mut native_streams = std::collections::HashSet::new();
        let mut pending_approvals = std::collections::BTreeSet::new();
        if native {
            let mut projected=Vec::new();
            for row in rows {
                let mut line=serde_json::to_vec(&row)?;line.push(b'\n');
                let Ok(record)=Record::from_line(&line) else {continue};
                if !canonical_state.apply(&record) {continue;}
                project_custody(&mut unresolved_custody, &record.body);
                match &record.body {
                    Event::Lifecycle { name, payload } if name == "side_question_started"
                        || name == "side_question_usage"
                        || (matches!(name.as_str(), "auth_dispatch" | "auth_fallback") && payload["purpose"] == "side_question") => {
                        if let Some(id) = payload["sideSessionId"].as_str() {
                            if side_ids.insert(id.to_owned()) {
                                previous_side = Some((id.to_owned(), false));
                            }
                            if let Some((_, completed)) = previous_side.as_mut().filter(|(latest, _)| latest == id) {
                                *completed = name == "side_question_usage";
                            }
                        }
                    }
                    Event::Lifecycle{name,payload} if name=="fork_prompt_basis" => {fork_prompt_basis=Some(payload.clone());}
                    Event::Lifecycle{name,payload} if name=="model_cache_routing" => {
                        last_cache_route=payload.pointer("/routing/binding").and_then(|v|serde_json::from_value(v.clone()).ok());
                    }
                    Event::MessageStarted{message_id,message} if message.role==canonical::types::Role::Assistant=>{
                        native_streams.insert(message_id.clone());
                    }
                    Event::Lifecycle{name,payload} if payload["schema"]=="ox.execution.v1"=>{
                        if let Some(id)=payload["id"].as_str().filter(|id|!id.is_empty()) {
                            if name=="execution_approval_requested" {
                                pending_approvals.insert(id.to_owned());
                            } else if name=="execution_approval_resolved" {
                                pending_approvals.remove(id);
                            }
                        }
                    }
                    Event::StateRecorded{name,value} if name=="branch_head"=>recorded_head=Some(value.as_str().map(str::to_owned)),
                    Event::StateRecorded{name,value} if name!="session" && name!="branch_head"=>recorded_head=Some(value["id"].as_str().map(str::to_owned)),
                    Event::MessageRecorded{message_id,..}=>recorded_head=Some(Some(message_id.clone())),
                    _=>{}
                }
                if let Some(entry)=canonical::entry_view(&record){projected.push(entry);}
                canonical_lines.push_back(line);
            }
            rows=projected;
        } else if writable {
            return Err("legacy session is read-only; import it into an OX canonical session before resuming".into());
        }
        if !writable {
            let candidate = rows.first().cloned().or_else(|| serde_json::from_slice::<Value>(&tail).ok());
            if let Some(header) = candidate {
                if super::migration::version(&header)? < 3 {
                    if !tail.is_empty() {
                        if let Ok(entry) = serde_json::from_slice(&tail) { rows.push(entry); }
                    }
                    super::migration::upgrade(&mut rows)?;
                }
            }
        }
        let header = rows.first().ok_or("missing session header")?.clone();
        if writable && super::migration::version(&header)? < 3 {
            return Err("legacy session is read-only; use import_jsonl to create a v3 copy".into());
        }
        if header["type"] != "session"
            || header["id"].as_str().is_none_or(str::is_empty)
            || !header["cwd"].is_string()
        {
            return Err("invalid or unsupported session header".into());
        }
        let mut session = Self {
            file,
            path: path.to_owned(),
            header,
            fork_prompt_basis,
            entries: vec![],
            management_title_index: None,
            unresolved_custody,
            last_cache_route,
            previous_side,
            index: HashMap::new(),
            leaf: None,
            writable,
            grouping_records: false,
            canonical: canonical_state, pending_records: canonical_lines, streaming_message: None,
            output_turn: None,
            backlog: Default::default(), save_error: None,
        };
        for entry in rows.into_iter().skip(1) {
            if session.validate(&entry).is_err() { continue; }
            session.index_entry(entry);
        }
        if let Some(head)=recorded_head.filter(|head|head.as_ref().is_none_or(|id|session.index.contains_key(id))) {
            session.leaf=head;
        }
        if writable && session.file.metadata()?.len() != committed {
            session.file.set_len(committed)?;
            session.file.sync_data()?;
        }
        session.file.seek(SeekFrom::End(0))?;
        if writable && native {
            for id in pending_approvals {
                session.record_execution("execution_approval_resolved",json!({
                    "schema":"ox.execution.v1","id":id,"allowed":false,
                    "reason":"runtime_restarted","recoveryObservation":true
                }))?;
            }
            let interrupted:Vec<_>=session.canonical.messages.iter().filter(|message|message.status==canonical::journal::MessageStatus::Streaming).map(|message|message.message_id.clone()).collect();
            for message_id in interrupted {session.append_canonical(Event::MessageInterrupted{message_id,reason:"runtime restarted before message completion".into()})?;}
            session.recover_tools(&native_streams)?;
        }
        if native {session.pending_records.push_back(Vec::new());}
        Ok(session)
    }

    pub fn append_message(&mut self, message: Value) -> Result<String> {
        self.append("message", json!({"message":message}))
    }

    pub fn omit_context_entries(&mut self, entry_ids: &[String]) -> Result<String> {
        self.append("context_omission", json!({"entryIds":entry_ids}))
    }

    pub fn import_snapshot(source: &Self, destination: &Path, cwd: &Path) -> Result<Self> {
        Self::publish_entries(source, destination, cwd, &source.entries, None, None)
    }

    pub(crate) fn publish_entries(
        source: &Self,
        destination: &Path,
        cwd: &Path,
        entries: &[Value],
        cache_route: Option<&ox_ai::prompt_cache::InheritedCacheRoute>,
        basis: Option<Value>,
    ) -> Result<Self> {
        let absolute_destination = std::path::absolute(destination)?;
        let destination = absolute_destination.as_path();
        let parent = destination
            .parent()
            .ok_or("import destination has no parent")?;
        std::fs::create_dir_all(parent)?;
        let temporary = parent.join(format!(".import-{}.tmp", uuid::Uuid::new_v4()));
        let mut options = OpenOptions::new();
        options.read(true).write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(&temporary)?;
        let _cleanup = TemporaryFile(temporary.clone());
        super::writer_lease::try_lock(&file)?;
        let mut header = source.header.clone();
        header["runtime"] = json!("ox");
        header["id"] = json!(session_id(destination));
        header["timestamp"] = json!(chrono::Utc::now().to_rfc3339());
        header["cwd"] = json!(cwd);
        header["parentSession"] = json!(source.path);
        header["parentSessionId"] = source.header["id"].clone();
        header["parentRuntime"] = source.header.get("runtime").cloned().unwrap_or(json!("ox"));
        ox_ai::prompt_cache::InheritedCacheRoute::write_header(&mut header, cache_route);
        if let Some(fields) = header.as_object_mut() { fields.remove("forkPromptBases"); }
        let cut = entries.last().and_then(|entry|entry["id"].as_str());
        let fork_prompt_basis=basis.map(|basis|json!({"cut":cut,"basis":basis}));
        let mut session = Self {
            file,
            path: temporary.clone(),
            header,
            fork_prompt_basis,
            last_cache_route: None,
            previous_side: None,
            entries: vec![],
            management_title_index: None,
            unresolved_custody: Default::default(),
            index: HashMap::new(),
            leaf: None,
            writable: true,
            grouping_records: false,
            canonical: State::default(), pending_records: Default::default(), streaming_message: None,
            output_turn: None,
            backlog: Default::default(), save_error: None,
        };
        session.write_record(&session.header.clone())?;
        if let Some(basis)=session.fork_prompt_basis.clone() {session.record_execution("fork_prompt_basis",basis)?;}
        for entry in entries {
            session.validate(entry)?;
            session.write_record(entry)?;
            session.index_entry(entry.clone());
        }
        session.write_backlog(true)?;
        session.pending_records.push_back(Vec::new());
        std::fs::hard_link(&temporary, destination)?;
        session.path = destination.to_owned();
        #[cfg(unix)]
        File::open(parent)?.sync_all()?;
        Ok(session)
    }

    pub fn append(&mut self, kind: &str, fields: Value) -> Result<String> {
        let mut entry = fields
            .as_object()
            .ok_or("entry fields must be an object")?
            .clone();
        let id = if kind == "message" && fields["message"]["role"] == "assistant" {
            self.streaming_message.take().unwrap_or_else(||uuid::Uuid::new_v4().to_string())
        } else { uuid::Uuid::new_v4().to_string() };
        entry.insert("type".into(), json!(kind));
        entry.insert("id".into(), json!(id));
        entry.insert("parentId".into(), json!(self.leaf));
        entry.insert("timestamp".into(), json!(chrono::Utc::now().to_rfc3339()));
        let entry = Value::Object(entry);
        self.validate(&entry)?;
        self.write_record(&entry)?;
        self.index_entry(entry);
        Ok(id)
    }

    pub fn branch(&mut self, leaf: Option<&str>) -> Result<()> {
        if leaf.is_some_and(|id| !self.index.contains_key(id)) {
            return Err("unknown branch leaf".into());
        }
        if self.writable { self.append_canonical(Event::StateRecorded{name:"branch_head".into(),value:json!(leaf)})?; }
        self.leaf = leaf.map(str::to_owned);
        Ok(())
    }

    pub fn active_messages(&self) -> Vec<Value> {
        super::context::messages(self)
    }

    pub fn active_entries(&self) -> Vec<&Value> {
        self.entries_to(self.leaf.as_deref())
            .expect("validated active path")
    }

    pub fn entries_to(&self, leaf: Option<&str>) -> Result<Vec<&Value>> {
        let mut path = vec![];
        let mut cursor = leaf;
        while let Some(id) = cursor {
            let entry = &self.entries[*self.index.get(id).ok_or("unknown branch entry")?];
            path.push(entry);
            cursor = entry["parentId"].as_str();
        }
        path.reverse();
        Ok(path)
    }

    pub fn entries(&self) -> &[Value] {
        &self.entries
    }

    pub fn leaf_id(&self) -> Option<&str> {
        self.leaf.as_deref()
    }

    fn validate(&self, entry: &Value) -> Result<()> {
        let id = entry["id"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or("missing entry id")?;
        if self.index.contains_key(id) {
            return Err("duplicate entry id".into());
        }
        if entry["type"]
            .as_str()
            .is_none_or(|kind| kind.is_empty() || kind == "session")
        {
            return Err("invalid entry type".into());
        }
        match entry.get("parentId") {
            Some(Value::Null) => {}
            Some(Value::String(parent)) if self.index.contains_key(parent) => {}
            _ => return Err("missing, forward or unknown parent".into()),
        }
        if entry["type"] == "message" && !entry["message"].is_object() {
            return Err("missing message object".into());
        }
        if entry["type"] == "context_omission" {
            let ids = entry["entryIds"].as_array().filter(|ids| !ids.is_empty())
                .ok_or("context omission requires message entry IDs")?;
            let ancestry = self.entries_to(entry["parentId"].as_str())?;
            let messages: std::collections::HashSet<_> = ancestry.iter()
                .filter(|entry| entry["type"] == "message")
                .filter_map(|entry| entry["id"].as_str()).collect();
            let mut seen = std::collections::HashSet::new();
            for id in ids {
                let id = id.as_str().ok_or("invalid context omission entry ID")?;
                if !messages.contains(id) || !seen.insert(id) {
                    return Err("context omission requires unique ancestral message IDs".into());
                }
            }
        }
        if entry["type"] == "context_edit" {
            let target = entry["targetId"].as_str().ok_or("context edit requires a target ID")?;
            let ancestry = self.entries_to(entry["parentId"].as_str())?;
            let target = ancestry.into_iter().find(|entry| entry["id"] == target)
                .ok_or("context edit target is not an active ancestor")?;
            if target["type"] != "custom_message" && !(target["type"] == "message"
                && matches!(target["message"]["role"].as_str(), Some("user" | "assistant" | "toolResult"))) {
                return Err("context edit target has no editable model content".into());
            }
            let replacement = entry.get("replacement").ok_or("context edit requires a replacement")?;
            if !replacement.is_null() && !(replacement.is_object()
                && (replacement["content"].is_string() || replacement["content"].is_array())) {
                return Err("context edit replacement must be null or contain string/array content".into());
            }
        }
        Ok(())
    }

    fn index_entry(&mut self, mut entry: Value) {
        if entry["type"] == "session_info" { self.management_title_index = Some(self.entries.len()); }
        let id = entry["id"].as_str().expect("validated id").to_owned();
        if entry["type"]=="message" {
            if let Some(message)=self.canonical.messages.iter().find(|message|message.message_id==id) {
                if let Some(provenance)=&message.provenance {
                    entry["message"]=canonical::restore_message(&message.message,&provenance["metadata"]);
                }
            }
        }
        self.index.insert(id.clone(), self.entries.len());
        self.leaf = Some(id);
        self.entries.push(entry);
    }

    fn write_record(&mut self, value: &Value) -> Result<()> {
        if value["type"] == "session" {
            let mut metadata=value.clone();
            if let Some(object)=metadata.as_object_mut(){for key in ["type","version","runtime"]{object.remove(key);}}
            self.group_records(|session| {
                session.append_canonical(Event::SessionOpened{runtime:Runtime::Ox})?;
                session.append_canonical(Event::StateRecorded{name:"session".into(),value:metadata})
            })?;
        } else if value["type"] == "message" {
            let Ok(message)=canonical::message_body(&value["message"]) else { return Ok(()); };
            let tool_result=if value["message"]["role"]=="toolResult" {
                value["message"]["toolCallId"].as_str().filter(|id|self.canonical.tools.get(*id).is_some_and(|tool|tool.status==canonical::journal::ToolStatus::Started)).map(|id|
                    Event::ToolCompleted{invocation_id:id.into(),result:message.content[0].clone()})
            }else{None};
            self.append_canonical(Event::MessageRecorded {
                message_id:value["id"].as_str().ok_or("missing message ID")?.into(),
                parent_id:value["parentId"].as_str().map(str::to_owned),
                timestamp:value["timestamp"].as_str().map(str::to_owned),
                message,metadata:canonical::metadata(&value["message"]),
            })?;
            if let Some(result)=tool_result{self.append_canonical(result)?;}
        } else {
            let name=value["type"].as_str().ok_or("missing state kind")?.to_owned();
            let mut state=value.clone();state.as_object_mut().ok_or("invalid state")?.remove("type");
            self.append_canonical(Event::StateRecorded{name,value:state})?;
        }
        Ok(())
    }

    pub(super) fn group_records(&mut self, record: impl FnOnce(&mut Self) -> Result<()>) -> Result<()> {
        self.grouping_records = true;
        let result = record(self);
        self.grouping_records = false;
        let saved = self.write_backlog(true);
        self.note_save(saved);
        result
    }

    pub(super) fn append_canonical(&mut self, event:Event) -> Result<()> {
        if !self.writable {
            return Err("session is open read-only".into());
        }
        let record=self.canonical.next(self.header["id"].as_str().ok_or("missing session ID")?,event)?;
        let bytes=record.to_line()?;
        self.canonical.apply(&record);
        project_custody(&mut self.unresolved_custody, &record.body);
        self.pending_records.push_back(bytes.clone());
        self.backlog.push_back(bytes);
        if !self.grouping_records {
            let saved = self.write_backlog(!matches!(record.body, Event::BlockDelta{..}));
            self.note_save(saved);
        }
        Ok(())
    }

    fn write_backlog(&mut self, sync: bool) -> Result<()> {
        while let Some(bytes) = self.backlog.front() {
            let start = self.file.stream_position()?;
            #[cfg(windows)]
            super::writer_lease::check_len(start.checked_add(bytes.len() as u64).ok_or("journal length overflow")?)?;
            if let Err(error) = self.file.write_all(bytes) {
                let _ = self.file.set_len(start);
                let _ = self.file.seek(SeekFrom::Start(start));
                return Err(error.into());
            }
            self.backlog.pop_front();
        }
        if sync {
            self.file.sync_data()?;
        }
        Ok(())
    }

    fn note_save(&mut self, saved: Result<()>) {
        match (saved, self.save_error.is_some()) {
            (Err(error), false) => {
                self.save_error = Some(error.to_string());
                let text = format!("The conversation is not saved yet ({error}). It goes on and is saved when the disk takes it.");
                let _ = self.append_canonical(Event::Lifecycle{name:"warning".into(),payload:json!({
                    "message":text,"error":text,"journal":"waiting"})});
            }
            (Ok(()), true) => {
                self.save_error = None;
                let _ = self.append_canonical(Event::Lifecycle{name:"info".into(),payload:json!({
                    "message":"The conversation is saved again.","journal":"saved"})});
            }
            _ => {}
        }
    }

    pub(crate) fn saved(&mut self) -> bool {
        let saved = self.write_backlog(true);
        let written = saved.is_ok();
        self.note_save(saved);
        written && self.backlog.is_empty()
    }

}

impl Drop for Session {
    fn drop(&mut self) {
        if !self.backlog.is_empty() {
            let _ = self.write_backlog(true);
        }
    }
}

fn project_custody(pending: &mut std::collections::BTreeSet<(String, String)>, event: &Event) {
    use ox_protocol::canonical::agents::Event as Agent;
    match event {
        Event::Lifecycle { name, payload } if name == "agent_supervisor_uncertain" => {
            pending.insert((payload["child_id"].as_str().unwrap_or("").into(), payload["attempt_id"].as_str().unwrap_or("").into()));
        }
        Event::Agent { record } => match &record.event {
            Agent::Completed { child_id, attempt_id, .. } | Agent::Failed { child_id, attempt_id, .. }
            | Agent::Cancelled { child_id, attempt_id } => { pending.remove(&(child_id.clone(), attempt_id.clone())); }
            Agent::Interrupted { child_id, attempt_id, reason } if reason != "parent restarted; no child execution was replayed" => {
                pending.remove(&(child_id.clone(), attempt_id.clone()));
            }
            _ => {}
        },
        _ => {}
    }
}

struct TemporaryFile(PathBuf);
impl Drop for TemporaryFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn read_records(file: &mut File) -> Result<(Vec<Value>, u64, Vec<u8>)> {
    let mut rows = vec![];
    let mut pending = vec![];
    let mut committed = 0;
    let mut chunk = [0u8; 8192];
    loop {
        let count = file.read(&mut chunk)?;
        if count == 0 {
            break;
        }
        for byte in &chunk[..count] {
            pending.push(*byte);
            if *byte == b'\n' {
                if let Ok(row) = serde_json::from_slice::<Value>(&pending) { rows.push(row); }
                committed += pending.len() as u64;
                pending.clear();
            }
        }
    }
    Ok((rows, committed, pending))
}

pub fn default_path(home: &Path, cwd: &Path) -> PathBuf {
    ox_protocol::paths::sessions_root(home, None)
        .join(ox_protocol::paths::encoded_cwd(cwd))
        .join(format!(
            "{}_{}.jsonl",
            chrono::Utc::now().format("%Y-%m-%dT%H-%M-%S%.3fZ"),
            uuid::Uuid::new_v4()
        ))
}

fn session_id(path: &Path) -> String {
    path.file_stem()
        .and_then(|stem| stem.to_str())
        .and_then(|stem| stem.rsplit_once('_').map(|(_, id)| id))
        .and_then(|id| uuid::Uuid::parse_str(id).ok())
        .unwrap_or_else(uuid::Uuid::new_v4)
        .to_string()
}
