use crate::session::tree::Session;
use ox_protocol::canonical::{agents::{Event, Limits, SpawnSpec, Status, ToolPolicy}, journal};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::{BTreeMap,BTreeSet}, path::PathBuf};
use tokio::{io::{AsyncBufReadExt, AsyncWriteExt, BufReader}, sync::{mpsc,oneshot,watch}, task::{JoinHandle,JoinSet}};
use super::{agent_config::Executor,child_executor::{self,Execution}};
#[path="graph_routes.rs"]
mod graph_routes;

fn observed_serving_model(message:&ox_protocol::canonical::message::CanonicalMessageBodyV1,metadata:&Value)->Option<String> {
    let served=message.facts.as_ref().and_then(|facts|facts.served_model.as_deref())
        .or_else(||metadata["responseModel"].as_str());
    let provider=message.facts.as_ref().and_then(|facts|facts.served_host.as_deref())
        .or_else(||metadata["provider"].as_str());
    provider.zip(served).map(|(provider,model)|format!("{provider}/{model}"))
}

#[derive(Debug)]
pub enum Update {
    Delivered { child: String, attempt: String, delivery: String },
    DeliveryRejected { child: String, attempt: String, delivery: String, reason: String },
    Outcome { child: String, attempt: String, status: Status, result: String },
    Context { child:String, attempt:String, payload:Value },
    Usage { child:String, attempt:String, usage:Value, model:Option<String> },
    Approval { child:String, attempt:String, payload:Value, resolved:bool },
    DecisionFailed { child:String, attempt:String, outer:String, reason:String },
    HumanInput { child:String, attempt:String, payload:Value, finished:bool },
    HumanReply { child:String, attempt:String, id:String, result:Value },
    Descendant { child:String, attempt:String, payload:Value },
    Graph {child:String,attempt:String,packet:super::graph::Packet},
}

struct AttemptContext {
    started_at_ms:u64,
    started:std::time::Instant,
    session:Value,
    source_ref:Value,
}

impl AttemptContext {
    fn observation(&self,child:&str,attempt:&str,terminal:bool,truncated:bool,exit_code:Option<i32>)->Value {
        let mut value=json!({"child_id":child,"attempt_id":attempt,
            "started_at_ms":self.started_at_ms,
            "observed_at_ms":chrono::Utc::now().timestamp_millis().max(0) as u64,
            "clock_basis":"supervised_native_child_attempt",
            "session":self.session,"source_ref":self.source_ref,"truncated":truncated});
        if terminal {
            value["duration_ms"]=json!(self.started.elapsed().as_millis().min(u128::from(u64::MAX)) as u64);
        }
        if let Some(code)=exit_code {value["exit_code"]=json!(code);}
        value
    }
}
pub(super) struct Handle { pub(super) commands: mpsc::UnboundedSender<Value>, task: JoinHandle<()>, task_joined:bool, pub(super) attempt:String, pid: Option<u32>, execution_pid:Option<u32>, executor:Executor, address:String, uncertainty_reported:bool }
pub struct Manager {
    pub(super) fork_basis: Option<std::sync::Arc<super::side_question::Basis>>,
    pub scope:super::agent_config::Scope,
    pub(crate) executor:Executor,
    approvals:super::approval_routes::Routes,
    pub(super) human_inputs:super::human_routes::Routes,
    descendants:BTreeMap<String,Value>,
    task_contexts:BTreeMap<String,Value>,
    recovered:bool,
    graph:super::graph::Mailbox,
    addresses:BTreeMap<String,String>,
    address_owner:Option<String>,
    pub updates: mpsc::Receiver<Update>,
    output: mpsc::Sender<Update>,
    pub(super) children: BTreeMap<String, Handle>,
    observed: watch::Sender<Value>,
    observed_parent: Option<String>,
    observed_sequence: u64,
    custody_sequence:u64,
    observed_custody_sequence:u64,
    waiters: JoinSet<()>,
    configuration_error:Option<String>,
}
impl Default for Manager {
    fn default() -> Self {
        let (output, updates) = mpsc::channel(128);let (observed,_)=watch::channel(Value::Null);
        Self { fork_basis:None,scope:Default::default(),executor:Executor::Subprocess,approvals:Default::default(),human_inputs:Default::default(),descendants:BTreeMap::new(),task_contexts:BTreeMap::new(),recovered:false,graph:Default::default(),addresses:BTreeMap::new(),address_owner:None,updates, output, children: BTreeMap::new(), observed, observed_parent:None,observed_sequence:0,custody_sequence:0,observed_custody_sequence:0,waiters:JoinSet::new(),configuration_error:None }
    }
}
impl Drop for Manager {
    fn drop(&mut self) { for handle in self.children.values() { if !handle.task_joined{handle.task.abort();} } }
}

#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case")]
pub enum Request {
    Spawn { request_id: String, task: String, #[serde(default)] model: Option<String>,
        #[serde(default, deserialize_with="crate::resources::roles::present")] role: Option<crate::resources::roles::Selection>,
        #[serde(default)] cwd: Option<PathBuf>, #[serde(default)] context: super::child_bootstrap::ChildContextMode,
        #[serde(default)] executor:Option<Executor>, #[serde(default)] tools: Option<ToolPolicy>,
        #[serde(default)] max_output_tokens: Option<u32>,
        #[serde(default)] reasoning_effort: Option<String> },
    Send { child_id: String, delivery_id: String, text: String },
    Cancel { child_id: String, request_id: String },
    Wait { child_id: String, #[serde(default)] timeout_ms: Option<u64> },
    List { #[serde(default)] cursor: Option<String> },
    RoleCatalog,
    RolePreview { role_id:String, spawn:Box<Request> },
    Close { child_id: String },
    Resume { child_id: String, request_id: String, task: String },
    Post {message_id:String,to:String,text:String,#[serde(default)] target_attempt:Option<String>,#[serde(default)] reply_to:Option<String>},
    Report {message_id:String,text:String,#[serde(default)] to:Option<String>,#[serde(default)] reply_to:Option<String>},
    AskParent {message_id:String,text:String,#[serde(default)] reply_to:Option<String>},
    Escalate {message_id:String,text:String,#[serde(default)] to:Option<String>,#[serde(default)] reply_to:Option<String>},
    Receive {#[serde(default)] limit:Option<usize>,#[serde(default)] timeout_ms:Option<u64>},
    Ack {delivery_keys:Vec<String>},
    Network {#[serde(default)] offset:usize},
}

#[derive(Debug,PartialEq,Eq)]
struct AuthorityTags {executor:Option<Executor>}

fn executor_tag(executor:Executor)->&'static str {
    match executor {Executor::Subprocess=>"subprocess",Executor::InProcess=>"in_process"}
}

fn deadline_after(ms:u64)->tokio::time::Instant {
    let now=tokio::time::Instant::now();
    now.checked_add(std::time::Duration::from_millis(ms)).unwrap_or(now+std::time::Duration::from_secs(86400*365*30))
}

fn authority_ref(parent:&str,executor:Executor)->String {
    format!("parent:{parent}|executor:{}",executor_tag(executor))
}

fn authority_tags(value:&str)->Result<AuthorityTags,String> {
    let mut segments=value.split('|');
    if segments.next().is_none_or(str::is_empty){return Err("invalid stored authority reference".into());}
    let mut executor=None;
    for segment in segments {
        if let Some(value)=segment.strip_prefix("executor:") {
            executor=Some(match value {
                "subprocess"=>Executor::Subprocess,
                "in_process"=>Executor::InProcess,
                _=>return Err("invalid stored executor".into()),
            });
        }
    }
    Ok(AuthorityTags{executor})
}

fn observed_legacy_executor(session:&Session,child:Option<&str>)->Result<Executor,String> {
    let Some(child)=child else{return Ok(Executor::Subprocess)};
    let file=match std::fs::File::open(child_path(session,child)) {
        Ok(file)=>file,
        Err(error) if error.kind()==std::io::ErrorKind::NotFound=>return Ok(Executor::Subprocess),
        Err(error)=>return Err(error.to_string()),
    };
    let mut observed=None;
    for line in std::io::BufRead::lines(std::io::BufReader::new(file)) {
        let mut line=line.map_err(|e|e.to_string())?;line.push('\n');
        let Ok(record)=journal::Record::from_line(line.as_bytes()) else {continue};
        if let journal::Event::Lifecycle{name,payload}=record.body {
            if name!="agent_executor"{continue;}
            let executor:Executor=serde_json::from_value(payload.get("executor").cloned().ok_or("legacy executor observation missing executor")?)
                .map_err(|_|"invalid legacy executor observation")?;
            observed=Some(executor);
        }
    }
    Ok(observed.unwrap_or(Executor::Subprocess))
}

const RESTART_INTERRUPTION:&str="parent restarted; no child execution was replayed";
const LIST_PAGE:usize=32;

fn recorded_processes_gone(pids:&[i64])->bool {
    #[cfg(unix)] {
        let gone=|pid:i64|libc::pid_t::try_from(pid).is_ok_and(|pid|unsafe{libc::kill(pid,0)}==-1
            &&std::io::Error::last_os_error().raw_os_error()==Some(libc::ESRCH));
        pids.iter().all(|pid|*pid>0&&gone(*pid)&&gone(-*pid))
    }
    #[cfg(not(unix))] {pids.is_empty()}
}

fn unresolved_supervisor_uncertainty(session:&Session)->Result<BTreeMap<(String,String),Vec<i64>>,String>{
    let file=std::fs::File::open(&session.path).map_err(|e|e.to_string())?;
    let mut unresolved=BTreeMap::new();
    for line in std::io::BufRead::lines(std::io::BufReader::new(file)) {
        let mut line=line.map_err(|e|e.to_string())?;line.push('\n');
        let Ok(record)=journal::Record::from_line(line.as_bytes()) else {continue};
        match record.body {
            journal::Event::Lifecycle{name,payload} if name=="agent_supervisor_uncertain"=>{
                let child=payload["child_id"].as_str().ok_or("supervisor uncertainty missing child ID")?;
                let attempt=payload["attempt_id"].as_str().ok_or("supervisor uncertainty missing attempt ID")?;
                let pids:Vec<i64>=["pid","execution_pid"].iter().filter_map(|field|payload[*field].as_i64()).collect();
                unresolved.insert((child.into(),attempt.into()),pids);
            }
            journal::Event::Agent{record}=>match record.event {
                Event::Completed{child_id,attempt_id,..}|Event::Failed{child_id,attempt_id,..}|Event::Cancelled{child_id,attempt_id}=>{
                    unresolved.remove(&(child_id,attempt_id));
                }
                Event::Interrupted{child_id,attempt_id,reason} if reason!=RESTART_INTERRUPTION=>{
                    unresolved.remove(&(child_id,attempt_id));
                }
                _=>{}
            },
            _=>{}
        }
    }
    Ok(unresolved)
}

impl Manager {
    fn reconcile_old_writers(&mut self,session:&Session)->Result<(),String>{
        if !self.recovered {
            let persisted=unresolved_supervisor_uncertainty(session)?;
            let persisted:Vec<_>=persisted.into_iter().filter(|((child,attempt),_)|!self.children.get(child).is_some_and(|handle|handle.attempt.as_str()==attempt.as_str())).collect();
            let writer_live=Self::child_writer_live(session).is_err();
            let standing:Vec<_>=persisted.into_iter().filter(|(_,pids)|writer_live||!recorded_processes_gone(pids)).map(|(key,_)|key).collect();
            if !standing.is_empty(){
                let sample=standing.iter().take(8).map(|(child,attempt)|format!("{child}@{attempt}")).collect::<Vec<_>>().join(", ");
                return Err(format!("persisted supervisor custody unresolved for {} child attempt(s) [{sample}]; a child journal writer or a recorded process may still run",standing.len()));
            }
        }
        if self.recovered{return Ok(());}
        if self.scope.depth!=0{self.recovered=true;return Ok(());}
        Self::child_writer_live(session)?;
        self.recovered=true;Ok(())
    }
    fn child_writer_live(session:&Session)->Result<(),String>{
        let base=child_path(session,"probe");let directory=base.parent().expect("child directory");
        let entries=match std::fs::read_dir(directory){Ok(entries)=>entries,Err(error) if error.kind()==std::io::ErrorKind::NotFound=>return Ok(()),Err(error)=>return Err(error.to_string())};
        for entry in entries {
            let entry=entry.map_err(|e|e.to_string())?;
            if Some(entry.file_name().as_os_str())==session.path.file_name(){continue;}
            if !entry.file_type().map_err(|e|e.to_string())?.is_file() || entry.path().extension().is_none_or(|e|e!="jsonl"){continue;}
            let file=std::fs::OpenOptions::new().read(true).write(true).open(entry.path()).map_err(|e|e.to_string())?;
            crate::session::writer_lease::try_lock(&file).map_err(|_|"previous agent tree still has a live journal writer; wait for shutdown before spawning")?;
        }
        Ok(())
    }
    pub fn configuration_unavailable(&mut self,root_session:String,error:String)->super::agent_config::Scope {
        self.configuration_error=Some(error);
        super::agent_config::Scope::root(root_session,Default::default())
    }
    pub fn policy_view(&self)->Value {
        json!({"configuration_available":self.configuration_error.is_none(),"configuration_error":self.configuration_error,"scope":self.scope,"depth_label":ox_protocol::agent_address::depth_label(self.scope.depth as usize),"running_direct":self.children.len(),"uncertain_direct":self.children.iter().filter_map(|(id,h)|h.uncertainty_reported.then_some(id)).collect::<Vec<_>>(),"pending_approvals":self.approvals.visible(),"pending_human_inputs":self.human_inputs.visible(),"active_descendants":self.descendants,"mailbox_pending":self.graph.inbox.len()})
    }
    pub(crate) fn management_approvals(&self) -> Vec<Value> {
        self.approvals.pending.iter().filter(|(_, route)| !route.sent)
            .map(|(id, route)| json!({"id":id,"child_id":route.child,"attempt_id":route.attempt})).collect()
    }
    pub(crate) fn management_child_approvals(&self, child: &str, attempt: &str) -> Vec<String> {
        self.approvals.pending.iter().filter(|(_, route)| !route.sent && route.child == child && route.attempt == attempt)
            .map(|(id, _)| id.clone()).collect()
    }
    pub fn decide_approval(&mut self,session:&mut Session,id:&str,allow:bool)->Result<Value,String>{
        self.drain(session)?;
        let route=self.approvals.pending.get(id).ok_or("no pending approval with this ID")?;
        if route.sent{return Err("approval decision already forwarded".into());}
        let state=session.agent_state().children.get(&route.child).ok_or("approval child missing")?;
        if state.attempt_id!=route.attempt || state.status!=Status::Running{return Err("stale child approval attempt".into());}
        let handle=self.children.get(&route.child).ok_or("approval child is not active")?;
        if handle.commands.is_closed() {return Err("child approval queue is closed".into());}
        let command=json!({"type":"execution_decision","id":format!("approval:{id}"),"request_id":route.inner,"allow":allow});
        session.record_execution("execution_approval_forwarded",json!({"id":id,"child_id":route.child,"attempt_id":route.attempt,"allow":allow})).map_err(|e|e.to_string())?;
        self.approvals.pending.get_mut(id).expect("known route").sent=true;
        let _=handle.commands.send(command);
        Ok(json!({"accepted":true,"forwarded":true,"id":id}))
    }
    fn publish(&mut self, session: &Session) {
        let parent=session.header["id"].as_str().unwrap_or("");
        if self.observed_parent.as_deref()!=Some(parent) && self.scope.depth==0 {
            self.scope.root_session=parent.into();self.scope.address=parent.into();self.recovered=false;
        }
        if self.observed_parent.as_deref()==Some(parent) && self.observed_sequence==session.agent_state().sequence && self.observed_custody_sequence==self.custody_sequence {return;}
        let children:serde_json::Map<String,Value>=session.agent_state().children.keys()
            .filter_map(|id|self.snapshot(session,id).ok().map(|value|(id.clone(),value))).collect();
        self.observed.send_replace(json!({"parent_id":parent,"children":children}));
        self.observed_parent=Some(parent.into());self.observed_sequence=session.agent_state().sequence;
        self.observed_custody_sequence=self.custody_sequence;
    }

    pub fn wait_while_busy(&mut self, session: &Session, child: String, timeout_ms: Option<u64>, reply: oneshot::Sender<Result<Value,String>>) {
        while self.waiters.try_join_next().is_some() {}
        let timeout=timeout_ms.unwrap_or(30000);
        if let Err(error)=self.snapshot(session,&child){let _=reply.send(Err(error));return;}
        self.publish(session);
        let parent=session.header["id"].as_str().unwrap_or("").to_owned();
        let mut state=self.observed.subscribe();
        self.waiters.spawn(async move {
            let deadline=deadline_after(timeout);
            let result=async {
                loop {
                    let current=state.borrow().clone();
                    if current["parent_id"]!=parent {return Err("parent session changed during wait".into());}
                    let snapshot=current["children"].get(&child).cloned().ok_or("child no longer available")?;
                    if snapshot["state"]["status"]!="running" {return Ok(snapshot);}
                    match tokio::time::timeout_at(deadline,state.changed()).await {
                        Err(_)=>return Ok(json!({"timed_out":true,"child":snapshot})),
                        Ok(Err(_))=>return Err("parent closed during wait".into()),
                        Ok(Ok(()))=>{}
                    }
                }
            }.await;
            let _=reply.send(result);
        });
    }

    pub fn active(&self) -> bool { !self.children.is_empty() }
    pub fn apply(&mut self, session: &mut Session, update: Update) -> Result<(), String> {
        let (child, attempt) = match &update {
            Update::Delivered { child, attempt, .. } | Update::DeliveryRejected { child, attempt, .. } | Update::Outcome { child, attempt, .. }
            | Update::Usage{child,attempt,..} | Update::Context{child,attempt,..}
            | Update::Approval{child,attempt,..} | Update::DecisionFailed{child,attempt,..} | Update::HumanInput{child,attempt,..} | Update::HumanReply{child,attempt,..} | Update::Descendant{child,attempt,..} | Update::Graph{child,attempt,..} => (child, attempt),
        };
        let Some(state) = session.agent_state().children.get(child) else { return Ok(()); };
        if &state.attempt_id != attempt || state.status != Status::Running { return Ok(()); }
        match &update {
            Update::Context{payload,..}=>{
                let child=child.clone();
                session.record_execution("agent_task_context",payload.clone()).map_err(|e|e.to_string())?;
                self.task_contexts.insert(child,payload.clone());
                self.custody_sequence=self.custody_sequence.saturating_add(1);
                self.publish(session);
                return Ok(());
            }
            Update::Usage{usage,model,..}=>{
                return session.record_execution("child_usage",json!({"child_id":child,"attempt_id":attempt,
                    "parent_id":session.header["id"],"model":model,"usage":usage,"includesDescendants":false,
                    "basis":"new assistant records from this child attempt; replay and descendant records excluded"}))
                    .map_err(|e|e.to_string());
            }
            Update::HumanInput{payload,finished,..}=>return self.child_input(session,child,attempt,payload,*finished),
            Update::HumanReply{id,result,..}=>return self.child_input_reply(session,child,attempt,id,result),
            Update::DeliveryRejected { child, attempt, delivery, reason } => {
                return session.record_execution("agent_delivery_rejected",json!({"child_id":child,"attempt_id":attempt,"delivery_id":delivery,"reason":reason})).map_err(|e|e.to_string());
            }
            Update::Graph{packet,..}=>{
                if let super::graph::Packet::Message{envelope}=packet {
                    let branch=self.address_for(session,child)?;
                    if envelope.source!=branch && !ox_protocol::agent_address::ancestor(&branch,&envelope.source){return Err("foreign graph source branch".into());}
                    if envelope.source==branch && envelope.source_attempt!=*attempt{return Err("foreign graph source attempt".into());}
                }
                return self.route_graph(session,packet.clone(),false);
            }
            Update::Approval{payload,resolved,..}=>{
                return if *resolved{self.approvals.resolved(session,child,attempt,payload)}else{self.approvals.receive(session,child,attempt,payload.clone())};
            }
            Update::DecisionFailed{outer,reason,..}=>{
                if self.approvals.pending.get(outer).is_some_and(|route|route.child==*child && route.attempt==*attempt){self.approvals.finish(session,outer,false,reason)?;}
                return Ok(());
            }
            Update::Descendant{payload,..}=>{
                let id=payload["child_id"].as_str().ok_or("descendant ID missing")?;
                let mut value=payload.clone();value["via_child"]=json!(child);
                session.record_execution("agent_descendant",value.clone()).map_err(|e|e.to_string())?;
                if value["status"]=="running"{self.descendants.insert(id.into(),value);}else{self.descendants.remove(id);}
                return Ok(());
            }
            _=>{}
        }
        let finished=matches!(&update,Update::Outcome{..});let finished_child=child.clone();
        if finished {
            self.approvals.close_child(session,child,attempt)?;
            self.child_input_ended(session,child,attempt)?;
            self.descendants.retain(|_,value|value["via_child"]!=*child);
        }
        let event = match update {
            Update::Delivered { child, delivery, .. } => Event::MessageDelivered { child_id: child, delivery_id: delivery },
            Update::Outcome { child, attempt, status, result } => match status {
                Status::Completed => Event::Completed { child_id: child, attempt_id: attempt, result },
                Status::Cancelled => Event::Cancelled { child_id: child, attempt_id: attempt },
                Status::Failed => Event::Failed { child_id: child, attempt_id: attempt, reason: result },
                _ => Event::Interrupted { child_id: child, attempt_id: attempt, reason: result },
            },
            _=>unreachable!("handled observation update"),
        };
        session.record_agent(event).map_err(|e| e.to_string())?;
        if finished {self.children.remove(&finished_child);}
        self.publish(session);
        Ok(())
    }

    pub fn drain(&mut self, session: &mut Session) -> Result<(), String> {
        self.human_inputs.recover(session)?;
        self.bind_addresses(session)?;
        while let Ok(update) = self.updates.try_recv() { self.apply(session, update)?; }
        self.publish_finished_uncertainty(session)?;
        self.publish(session);
        Ok(())
    }

    fn publish_finished_uncertainty(&mut self,session:&mut Session)->Result<(),String>{
        let finished:Vec<_>=self.children.iter().filter_map(|(child,handle)|{
            let terminal=session.agent_state().children.get(child).is_some_and(|state|state.attempt_id.as_str()==handle.attempt.as_str()&&state.status!=Status::Running);
            ((handle.task_joined||handle.task.is_finished())&&!handle.uncertainty_reported&&!terminal).then(||(child.clone(),handle.attempt.clone(),handle.executor,handle.pid,handle.execution_pid))
        }).collect();
        for (child,attempt,executor,pid,execution_pid) in finished {
            session.record_execution("agent_supervisor_uncertain",json!({"child_id":child,"attempt_id":attempt,"executor":executor,"pid":pid,"execution_pid":execution_pid,
                "reason":"supervisor finished without a canonical outcome; custody and reserved slots retained"})).map_err(|e|e.to_string())?;
            if let Some(handle)=self.children.get_mut(&child){handle.uncertainty_reported=true;}
            self.custody_sequence=self.custody_sequence.wrapping_add(1);
        }
        Ok(())
    }

    fn bind_addresses(&mut self,session:&Session)->Result<(),String>{
        let owner=session.header["id"].as_str().ok_or("missing session identity")?;
        if self.address_owner.as_deref()==Some(owner){return Ok(());}
        if self.address_owner.is_some(){self.graph=Default::default();self.descendants.clear();self.scope.attempt=uuid::Uuid::new_v4().to_string();}
        self.task_contexts.clear();
        if self.scope.depth==0{self.scope.address=owner.into();self.scope.root_session=owner.into();}
        let mut ordinals=BTreeMap::new();
        let file=std::fs::File::open(&session.path).map_err(|e|e.to_string())?;
        for line in std::io::BufRead::lines(std::io::BufReader::new(file)){
            let mut line=line.map_err(|e|e.to_string())?;line.push('\n');
            let Ok(record)=journal::Record::from_line(line.as_bytes()) else {continue};
            match record.body {
                journal::Event::Agent{record}=>{
                    if let Event::SpawnRequested{request_id,..}=record.event{let ordinal=ordinals.len();ordinals.insert(request_id,ordinal);}
                }
                journal::Event::Lifecycle{name,payload} if name=="agent_task_context"=>{
                    if let Some(child)=payload["child_id"].as_str().filter(|child|session.agent_state().children.get(*child)
                        .is_some_and(|state|payload["attempt_id"]==state.attempt_id)) {
                        self.task_contexts.insert(child.into(),payload);
                    }
                }
                _=>{}
            }
        }
        self.addresses.clear();
        for (id,child) in &session.agent_state().children{
            let Some(ordinal)=ordinals.get(&child.request_id).copied() else {continue};
            self.addresses.insert(id.clone(),ox_protocol::agent_address::child(&self.scope.address,ordinal));
        }
        self.address_owner=Some(owner.into());Ok(())
    }

    pub fn request(&mut self, session: &mut Session, cwd: &std::path::Path, request: Request, ceiling: ToolPolicy) -> Result<Value, String> {
        self.request_with_context(session, cwd, request, ceiling, 0, &[])
    }

    fn request_with_context(&mut self, session: &mut Session, cwd: &std::path::Path, request: Request, ceiling: ToolPolicy,
        generation: u64, excluded: &[String]) -> Result<Value, String> {
        self.drain(session)?;
        let (request,preview_role)=match request {
            Request::RolePreview{role_id,spawn}=>{
                if !matches!(&*spawn,Request::Spawn{role:None,..}){return Err("role preview requires a spawn without accepted selection".into());}
                (*spawn,Some(role_id))
            },
            request=>(request,None),
        };
        let result=match request {
            Request::RoleCatalog=>serde_json::to_value(super::role_snapshot::catalog(cwd)?).map_err(|e|e.to_string()),
            Request::RolePreview{..}=>Err("nested role preview unsupported".into()),
            Request::Post{message_id,to,text,target_attempt,reply_to}=>self.post_graph(session,message_id,to,super::graph::Kind::Message,text,target_attempt,reply_to),
            Request::Report{message_id,to,text,reply_to}=>self.post_upward(session,message_id,to,super::graph::Kind::Report,text,reply_to),
            Request::AskParent{message_id,text,reply_to}=>self.post_upward(session,message_id,None,super::graph::Kind::AskParent,text,reply_to),
            Request::Escalate{message_id,to,text,reply_to}=>self.post_upward(session,message_id,to,super::graph::Kind::Escalate,text,reply_to),
            Request::Receive{limit,..}=>Ok(self.receive_graph(limit)),
            Request::Ack{delivery_keys}=>self.ack_graph(session,delivery_keys),
            Request::Network{offset}=>self.network_graph(session,offset),
            Request::List{cursor} => {
                let native=session.agent_state();
                let ids:Vec<&String>=native.requests.keys().filter(|id|cursor.as_ref().is_none_or(|cursor|*id>cursor)).take(LIST_PAGE+1).collect();
                let mut value=json!({"parent_id":native.parent_id,"sequence":native.sequence,"requests":{},"children":{}});
                let mut listed=Vec::new();
                for id in ids.iter().take(LIST_PAGE).copied(){
                    let request=&native.requests[id];
                    value["requests"][id]=json!(request);
                    let Some(child_id)=request.child_id.as_ref().filter(|child_id|native.children.contains_key(*child_id)) else {continue};
                    value["children"][child_id]=json!(native.children[child_id]);
                    let Ok(mut snapshot)=self.snapshot(session,child_id) else {continue};
                    let fields=snapshot.as_object_mut().ok_or("invalid child projection")?;
                    fields.remove("state");
                    value["children"][child_id].as_object_mut().ok_or("invalid native child state")?.extend(std::mem::take(fields));
                    listed.push(child_id.clone());
                }
                value["policy"]=self.policy_view();
                for key in ["pending_approvals","pending_human_inputs"] {
                    if let Some(items)=value["policy"][key].as_array_mut(){items.retain(|item|item["child_id"].as_str().is_some_and(|child|listed.iter().any(|id|id==child)));}
                }
                if let Some(items)=value["policy"]["active_descendants"].as_object_mut(){items.retain(|_,item|item["via_child"].as_str().is_some_and(|child|listed.iter().any(|id|id==child)));}
                if ids.len()>LIST_PAGE {value["next_cursor"]=json!(ids[LIST_PAGE-1]);}
                Ok(value)
            },
            Request::Wait { child_id, .. } => self.snapshot(session, &child_id),
            Request::Spawn { request_id, task, model, role, cwd: child_cwd, context, executor, tools, max_output_tokens, reasoning_effort } => {
                let role_overrides=crate::resources::roles::Settings{model:model.clone(),reasoning_effort:reasoning_effort.clone(),tools:tools.clone(),instructions:None};
                let role_bearing=role.is_some()||preview_role.is_some();
                let input = super::child_bootstrap::ChildInputRequest { cwd: child_cwd, context, role };
                let mut scope=self.scope.child(session.header["id"].as_str().unwrap_or(""));
                scope.address=ox_protocol::agent_address::child(&self.scope.address,session.agent_state().requests.len());
                let model=model.unwrap_or_else(||"configured".into());
                let requested_tools=tools.unwrap_or(ToolPolicy::None);
                let limits=Some(Limits { tools: if role_bearing {requested_tools}else{ceiling.intersect(&requested_tools)}, max_seconds: u64::MAX,
                        max_turns: u32::MAX, max_output_tokens: max_output_tokens.unwrap_or(self.scope.config.default_max_output_tokens), reasoning_effort });
                if let Some(existing) = session.agent_state().requests.get(&request_id).filter(|_|preview_role.is_none()) {
                    let tags=authority_tags(&existing.spec.authority_ref)?;
                    let admitted=match tags.executor {
                        Some(executor)=>executor,
                        None=>observed_legacy_executor(session,existing.child_id.as_deref())?,
                    };
                    if executor.is_some_and(|requested|requested!=admitted){return Err("request ID conflicts with the admitted executor".into());}
                    let mut spec=SpawnSpec{task,model,authority_ref:existing.spec.authority_ref.clone(),limits};
                    if let (Some(new),Some(old))=(spec.limits.as_mut(),existing.spec.limits.as_ref()) {new.max_seconds=old.max_seconds;new.max_turns=old.max_turns;}
                    if existing.spec != spec { return Err("request ID conflicts with the admitted spawn".into()); }
                    super::child_bootstrap::check_replay(session, &request_id, &input, existing.child_id.as_deref())?;
                    return Ok(json!({"request":existing,"replayed":true}));
                }
                let executor=executor.unwrap_or(self.scope.config.executor);
                let spec = SpawnSpec { task, model,
                    authority_ref:authority_ref(session.header["id"].as_str().unwrap_or(""),executor),
                    limits };
                if preview_role.is_none(){
                    self.reconcile_old_writers(session)?;
                }
                let child_id = uuid::Uuid::new_v4().to_string();
                let attempt = uuid::Uuid::new_v4().to_string();
                scope.attempt=attempt.clone();
                let prepared = if role_bearing {
                    super::role_snapshot::prepare(session,cwd,input,&spec,&scope,&child_id,&self.scope,generation,excluded,&ceiling,&role_overrides,preview_role.as_deref())?
                } else {super::child_bootstrap::prepare_child(session, cwd, input, &spec, &scope, &child_id, &self.scope, generation, excluded)?};
                child_executor::validate(executor,&prepared.data.limits)?;
                if preview_role.is_some(){return Ok(json!({"selection":prepared.data.request.role,"accepted":prepared.data.role,"model":prepared.data.model,"limits":prepared.data.limits,"cwd":prepared.data.root.path,"executor":executor}));}
                session.record_agent(Event::SpawnRequested { request_id: request_id.clone(), spec: spec.clone() }).map_err(|e|e.to_string())?;
                let mut admission=json!({"request_id":request_id,"child_id":child_id,"request":prepared.data.request,"digest":prepared.digest});
                if prepared.data.role.is_some(){admission["role"]=json!(prepared.data.role);admission["accepted_limits"]=json!(prepared.data.limits);admission["accepted_model"]=prepared.data.model.clone();}
                session.append("child_admission",admission).map_err(|e|e.to_string())?;
                let mut effective_spec = spec.clone();
                effective_spec.limits = Some(prepared.data.limits.clone());
                if prepared.data.role.is_some(){effective_spec.model=format!("{}/{}",prepared.data.model["provider"].as_str().ok_or("role provider missing")?,prepared.data.model["id"].as_str().ok_or("role model missing")?);}
                let result = self.launch(session, &child_id, &effective_spec, false, &scope,executor, Some(prepared));
                match result {
                    Ok((process, receiver, sender, context)) => {
                        session.record_agent(Event::Spawned { request_id, child_id: child_id.clone(), attempt_id: attempt.clone() }).map_err(|e|e.to_string())?;
                        let observation=context.observation(&child_id,&attempt,false,false,None);
                        session.record_execution("agent_task_context",observation.clone()).map_err(|e|e.to_string())?;
                        self.task_contexts.insert(child_id.clone(),observation);
                        self.supervise(child_id.clone(), attempt, process, receiver, sender, effective_spec, &scope,executor,context);
                        self.snapshot(session, &child_id)
                    }
                    Err(error) => {
                        session.record_agent(Event::SpawnFailed { request_id, reason: error.clone() }).map_err(|e|e.to_string())?;
                        Err(error)
                    }
                }
            }
            Request::Send { child_id, delivery_id, text } => {
                if let Some(delivery)=session.agent_state().children.get(&child_id).and_then(|c|c.messages.get(&delivery_id)) {
                    if delivery.text!=text {return Err("delivery ID conflicts with accepted text".into());}
                    return self.snapshot(session,&child_id);
                }
                let handle = self.children.get(&child_id).ok_or("no active child process")?;
                if handle.commands.is_closed() {return Err("child command queue closed".into());}
                session.record_agent(Event::MessageAccepted { child_id: child_id.clone(), delivery_id: delivery_id.clone(), text: text.clone() }).map_err(|e|e.to_string())?;
                let _ = handle.commands.send(json!({"id":format!("delivery:{delivery_id}"),"type":"child_delivery","message":text,
                    "delivery":{"delivery_id":delivery_id,"session_id":child_id,"attempt_id":handle.attempt}}));
                self.snapshot(session, &child_id)
            }
            Request::Cancel { child_id, request_id } => {
                if session.agent_state().children.get(&child_id).is_some_and(|c|c.cancellation.as_deref()==Some(&request_id)) {
                    return self.snapshot(session,&child_id);
                }
                let handle = self.children.get(&child_id).ok_or("no active child process")?;
                if handle.commands.is_closed() {return Err("child command queue closed".into());}
                session.record_agent(Event::CancellationRequested { child_id: child_id.clone(), request_id: request_id.clone() }).map_err(|e|e.to_string())?;
                let _ = handle.commands.send(json!({"id":format!("cancel:{request_id}"),"type":"abort"}));
                self.snapshot(session, &child_id)
            }
            Request::Close { child_id } => {
                if session.agent_state().children.get(&child_id).is_some_and(|c|c.closed) {return self.snapshot(session,&child_id);}
                session.record_agent(Event::Closed { child_id: child_id.clone() }).map_err(|e|e.to_string())?;
                self.snapshot(session, &child_id)
            }
            Request::Resume { child_id, request_id, task } => {
                if let Some(resume)=session.agent_state().children.get(&child_id).and_then(|c|c.resumes.get(&request_id)) {
                    if resume.task!=task{return Err("resume request ID conflicts with its task".into());}
                    return self.snapshot(session,&child_id);
                }
                if self.children.contains_key(&child_id) { return Err("child process has not been reaped".into()); }
                let child = session.agent_state().children.get(&child_id).ok_or("unknown child")?;
                if child.status == Status::Running { return Err("child is running".into()); }
                let mut spec = session.agent_state().requests[&child.request_id].spec.clone();
                let tags=authority_tags(&spec.authority_ref)?;
                let executor=match tags.executor {Some(executor)=>executor,None=>observed_legacy_executor(session,Some(&child_id))?};
                let mut scope=self.scope.child(session.header["id"].as_str().unwrap_or(""));
                scope.address=self.address_for(session,&child_id)?;
                self.reconcile_old_writers(session)?;
                if task.is_empty() { return Err("resume requires an explicit task".into()); }
                spec.task = task;
                if let Some(limits)=spec.limits.as_mut() {
                    limits.tools=ceiling.intersect(&limits.tools);
                    if limits.reasoning_effort.is_none() {
                        let snapshot=Session::read_snapshot(&child_path(session,&child_id)).map_err(|e|e.to_string())?;
                        let (_,effort)=crate::session::view::configuration(&snapshot);
                        limits.reasoning_effort=Some(effort);
                    }
                }
                let attempt = uuid::Uuid::new_v4().to_string();
                scope.attempt=attempt.clone();
                let snapshot = Session::read_snapshot(&child_path(session,&child_id)).map_err(|e|e.to_string())?;
                if snapshot.uncertain_tools() { return Err("child tool outcome uncertain; explicit reconciliation required before resume".into()); }
                let prepared = super::child_bootstrap::PreparedChild::load(&snapshot)?;
                super::child_bootstrap::check_replay(session, &session.agent_state().children[&child_id].request_id, &prepared.data.request, Some(&child_id))?;
                if prepared.data.role.is_some(){
                    let mut limits=prepared.data.limits.clone();limits.tools=limits.tools.intersect(&ceiling);
                    spec.limits=Some(limits);
                    spec.model=format!("{}/{}",prepared.data.model["provider"].as_str().ok_or("role provider missing")?,prepared.data.model["id"].as_str().ok_or("role model missing")?);
                }
                spec.limits = Some(prepared.effective_limits(spec.limits.as_ref().ok_or("child limits missing")?));
                let (process, receiver, sender, context) = self.launch(session, &child_id, &spec, true, &scope,executor, Some(prepared))?;
                session.record_agent(Event::Resumed { child_id: child_id.clone(), attempt_id: attempt.clone(), request_id, task: spec.task.clone() }).map_err(|e|e.to_string())?;
                let observation=context.observation(&child_id,&attempt,false,false,None);
                session.record_execution("agent_task_context",observation.clone()).map_err(|e|e.to_string())?;
                self.task_contexts.insert(child_id.clone(),observation);
                self.supervise(child_id.clone(), attempt, process, receiver, sender, spec, &scope,executor,context);
                self.snapshot(session, &child_id)
            }
        };
        self.publish(session);
        result
    }

    pub(crate) fn management_custody_uncertain(&self, session: &Session, child: &str) -> Result<bool, String> {
        let state = session.agent_state().children.get(child).ok_or("unknown child")?;
        let handle = self.children.get(child);
        if handle.is_some_and(|handle| handle.attempt != state.attempt_id) {
            return Err("child handle does not match current attempt".into());
        }
        Ok(handle.is_some_and(|handle| handle.uncertainty_reported || handle.task.is_finished())
            || (handle.is_none() && state.status == Status::Running)
            || (state.status == Status::Interrupted && state.outcome.as_deref() == Some(RESTART_INTERRUPTION)))
    }

    fn snapshot(&self, session: &Session, child: &str) -> Result<Value, String> {
        let parent=session.header["id"].as_str().ok_or("parent identity missing")?;
        let native=session.agent_state();
        let state=native.children.get(child).ok_or("unknown child")?;
        let request=native.requests.get(&state.request_id).ok_or("child admission missing")?;
        let tags=authority_tags(&request.spec.authority_ref)?;
        let executor=match tags.executor {
            Some(executor)=>executor,
            None=>observed_legacy_executor(session,Some(child))?,
        };
        let handle=self.children.get(child);
        if let Some(handle)=handle {
            if handle.attempt!=state.attempt_id {return Err("child handle does not match the current attempt".into());}
        }
        let address=self.addresses.get(child).filter(|_|self.address_owner.as_deref()==Some(parent))
            .or_else(||handle.map(|handle|&handle.address)).ok_or("cached child address unavailable")?;
        let root=address.split('/').next().ok_or("child root identity missing")?;
        let depth=ox_protocol::agent_address::depth(address);
        let custody_uncertain=handle.is_some_and(|handle|handle.uncertainty_reported)
            || (handle.is_none() && state.status==Status::Running)
            || (state.status==Status::Interrupted && state.outcome.as_deref()==Some(RESTART_INTERRUPTION));
        let mut snapshot=json!({"child_id":child,"state":state,"parent_id":parent,"root_id":root,
            "depth":depth,"depth_label":ox_protocol::agent_address::depth_label(depth),"address":address,"attempt_id":state.attempt_id,
            "pid":handle.and_then(|h|h.pid),
            "execution_pid":handle.and_then(|h|h.execution_pid),
            "executor":executor,
            "custody_uncertain":custody_uncertain,"liveness":"not_checked",
            "session_file":child_path(session,child)});
        if let Some(context)=self.task_contexts.get(child).filter(|context|context["attempt_id"]==state.attempt_id) {
            snapshot["context"]=context.clone();
        }
        if let Some(admission)=session.entries().iter().find(|row|row["type"]=="child_admission"&&row["child_id"]==child&&row["request_id"]==state.request_id&&row.get("role").is_some()) {
            snapshot["role"]=json!({"requested":admission["request"]["role"],"accepted":admission["role"],"accepted_limits":admission["accepted_limits"],"accepted_model":admission["accepted_model"],"applied":super::role_observation::observe(session,child,&state.attempt_id,admission)});
        }
        Ok(snapshot)
    }

    fn address_for(&self,session:&Session,child:&str)->Result<String,String>{
        if let Some(address)=self.addresses.get(child){return Ok(address.clone());}
        if let Some(handle)=self.children.get(child){return Ok(handle.address.clone());}
        let path=child_path(session,child);
        if let Ok(snapshot)=Session::read_snapshot(&path){
            if let Some(address)=snapshot.header["agentAddress"].as_str(){return Ok(address.into());}
        }
        let request=&session.agent_state().children.get(child).ok_or("unknown child")?.request_id;
        let file=std::fs::File::open(&session.path).map_err(|e|e.to_string())?;
        let mut ordinal=0usize;
        for line in std::io::BufRead::lines(std::io::BufReader::new(file)) {
            let mut line=line.map_err(|e|e.to_string())?;line.push('\n');
            let Ok(record)=journal::Record::from_line(line.as_bytes()) else {continue};
            if let journal::Event::Agent{record}=record.body {
                if let Event::SpawnRequested{request_id,..}=record.event {
                    if &request_id==request{return Ok(ox_protocol::agent_address::child(&self.scope.address,ordinal));}
                    ordinal=ordinal.checked_add(1).ok_or("agent ordinal overflow")?;
                }
            }
        }
        Err("child admission address missing".into())
    }

    fn launch(&self, session: &Session, child: &str, spec: &SpawnSpec, resume: bool, scope:&super::agent_config::Scope,executor:Executor,
        prepared: Option<super::child_bootstrap::PreparedChild>)
        -> Result<(Execution, mpsc::UnboundedReceiver<Value>, mpsc::UnboundedSender<Value>, AttemptContext), String> {
        let limits = spec.limits.as_ref().ok_or("child limits missing")?;
        child_executor::validate(executor,limits)?;
        let path = child_path(session, child);
        let prepared = prepared.ok_or("child bootstrap admission missing")?;
        let cwd = &prepared.data.root.path;
        let header=if resume {
            let snapshot = Session::read_snapshot(&path).map_err(|e|e.to_string())?;
            snapshot.header.clone()
        } else {
            let cache = self.fork_basis.as_deref().and_then(|basis|basis.child_binding(session,&prepared.data));
            let mut child_session = Session::create_child_address_with_cache(&path,cwd,session,&scope.address,cache).map_err(|e|e.to_string())?;
            prepared.persist(&mut child_session)?;
            child_session.header.clone()
        };
        let target=super::management::native_session_target(&header).ok_or("child native session target unavailable")?;
        let context=AttemptContext {started_at_ms:chrono::Utc::now().timestamp_millis().max(0) as u64,
            started:std::time::Instant::now(),session:target,
            source_ref:json!({"journal_path":path,"native_id":header["id"]})};
        let process=child_executor::launch(&path,cwd,limits,scope,executor,self.scope.depth==0 || self.executor==Executor::InProcess)?;
        let (sender, receiver) = mpsc::unbounded_channel();
        Ok((process,receiver,sender,context))
    }

    fn supervise(&mut self, child: String, attempt: String, process: Execution, receiver: mpsc::UnboundedReceiver<Value>, sender: mpsc::UnboundedSender<Value>, spec: SpawnSpec, scope:&super::agent_config::Scope,executor:Executor,context:AttemptContext) {
        let output = self.output.clone();
        let id = child.clone();
        let pid=process.owner.pid();
        let execution_pid=process.owner.execution_pid();
        debug_assert_eq!(process.owner.executor(),executor);
        let address=scope.address.clone();
        let handle_attempt=attempt.clone();
        let task = tokio::spawn(async move {
            supervise_with_context(process,receiver,output,child,attempt,spec,address,Some(context)).await;
        });
        self.addresses.insert(id.clone(),scope.address.clone());
        self.children.insert(id,Handle { commands:sender, task, task_joined:false, attempt:handle_attempt, pid, execution_pid, executor, address:scope.address.clone(),uncertainty_reported:false });
    }

    pub async fn shutdown(&mut self, session: &mut Session) {
        for handle in self.children.values() { let _=handle.commands.send(json!({"type":"__shutdown"})); }
        let handles = std::mem::take(&mut self.children);
        for (child,mut handle) in handles {
            if handle.task_joined||handle.task.is_finished(){
                while let Ok(update)=self.updates.try_recv(){if let Err(error)=self.apply(session,update){eprintln!("agent shutdown persistence failed: {error}");}}
            }else{
                let deadline=tokio::time::Instant::now()+std::time::Duration::from_secs(4);
                loop {
                    tokio::select! {
                        _=&mut handle.task=>{
                            handle.task_joined=true;
                            while let Ok(update)=self.updates.try_recv(){if let Err(error)=self.apply(session,update){eprintln!("agent shutdown persistence failed: {error}");}}
                            break;
                        },
                        update=self.updates.recv()=>{if let Some(update)=update{if let Err(error)=self.apply(session,update){eprintln!("agent shutdown persistence failed: {error}");}}},
                        _=tokio::time::sleep_until(deadline)=>{handle.task.abort();let _=(&mut handle.task).await;handle.task_joined=true;break;},
                    }
                }
            }
            let terminal=session.agent_state().children.get(&child).is_some_and(|state|state.attempt_id.as_str()==handle.attempt.as_str()&&state.status!=Status::Running);
            if !terminal{self.children.insert(child,handle);}
        }
        let _=self.drain(session);
    }
}

pub(crate) fn child_path(session: &Session, child: &str) -> PathBuf {
    if session.header["agentParent"].is_string() {
        if let Some(parent)=session.path.parent().filter(|path|path.extension().is_some_and(|ext|ext=="agents")) {
            return parent.join(format!("child_{child}.jsonl"));
        }
    }
    session.path.with_extension("agents").join(format!("child_{child}.jsonl"))
}

async fn send(input: &mut child_executor::Input, value: Value) -> Result<(),String> {
    let mut bytes=serde_json::to_vec(&value).map_err(|e|e.to_string())?; bytes.push(b'\n');
    input.write_all(&bytes).await.map_err(|e|e.to_string())
}

async fn supervise_with_context(process: Execution, mut commands: mpsc::UnboundedReceiver<Value>, output: mpsc::Sender<Update>, child: String, attempt: String, spec: SpawnSpec,address:String,context:Option<AttemptContext>) {
    let Execution{mut input,output:reader,mut owner}=process;
    let mut reader = BufReader::new(reader);
    let limits = spec.limits.as_ref().expect("admitted limits");
    let mut last = String::new();
    let mut excerpt_truncated=false;
    let mut deliveries = BTreeSet::<String>::new();
    let mut cancelled = false;
    let mut replay = true;
    let mut canonical = journal::State::default();
    let mut ordinals=BTreeMap::new();
    let mut own_usage=BTreeMap::<String,Value>::new();
    let mut last_model=None;
    let work = async {
        let mut prompted = false;
        if spec.model != "configured" {
            let (provider,model) = spec.model.split_once('/').ok_or("model must be provider/model")?;
            send(&mut input,json!({"type":"set_model","id":"select","provider":provider,"modelId":model})).await?;
        } else {
            send(&mut input,json!({"type":"get_available_thinking_levels","id":"levels"})).await?;
        }
        let mut bytes=Vec::new();
        loop {
            tokio::select! {
                command = commands.recv() => {
                    let command=command.ok_or("parent shutdown")?;
                    if command["type"]=="__shutdown" {return Err("parent shutdown".into());}
                    if command["type"]=="abort" { cancelled=true;if !prompted{return Err("aborted".into());} }
                    if command["type"]=="child_delivery" {
                        let delivery=command["id"].as_str().and_then(|id|id.strip_prefix("delivery:")).ok_or("invalid internal delivery ID")?;
                        deliveries.insert(delivery.into());
                    }
                    send(&mut input,command).await?;
                }
                read = reader.read_until(b'\n', &mut bytes) => {
                    if read.map_err(|e|e.to_string())?==0 { return Err("child exited before settlement".into()); }
                    let line=std::mem::take(&mut bytes);
                    let Ok(value)=serde_json::from_slice::<Value>(&line) else {continue};
                    if value["type"]=="canonical_replay_end" { replay=false; continue; }
                    if value["type"]=="response" {
                        if let Some(id)=value["id"].as_str().and_then(|id|id.strip_prefix("human:")) {
                            output.send(Update::HumanReply{child:child.clone(),attempt:attempt.clone(),id:id.into(),result:value.clone()}).await.map_err(|_|"parent output closed")?;
                        }
                    }
                    if value["type"]=="response" && value["success"]==false && matches!(value["id"].as_str(),Some("initial"|"select"|"levels"|"thinking")) {
                        return Err(value["error"].as_str().unwrap_or("child request refused").to_owned());
                    }
                    if value["type"]=="response" && value["success"]==false {
                        if let Some(id)=value["id"].as_str().and_then(|id|id.strip_prefix("delivery:")) {
                            if deliveries.remove(id) {
                                output.send(Update::DeliveryRejected {child:child.clone(),attempt:attempt.clone(),delivery:id.into(),
                                    reason:value["error"].as_str().unwrap_or("child refused delivery").chars().take(512).collect()}).await.map_err(|_|"parent output closed")?;
                            }
                        }
                        if let Some(outer)=value["id"].as_str().and_then(|id|id.strip_prefix("approval:")) {
                            output.send(Update::DecisionFailed{child:child.clone(),attempt:attempt.clone(),outer:outer.into(),reason:value["error"].as_str().unwrap_or("child refused approval").into()}).await.map_err(|_|"parent output closed")?;
                        }
                    }
                    if !prompted && value["type"]=="response" && value["id"]=="select" && value["success"]==true {
                        send(&mut input,json!({"type":"get_available_thinking_levels","id":"levels"})).await?;
                    }
                    if !prompted && value["type"]=="response" && value["id"]=="levels" && value["success"]==true {
                        let levels=value["data"]["levels"].as_array().ok_or("child reasoning levels unavailable")?;
                        let effort=limits.reasoning_effort.clone().or_else(||["low","off","minimal"].into_iter().find(|level|levels.iter().any(|v|v==level)).map(str::to_owned))
                            .or_else(||levels.first().and_then(Value::as_str).map(str::to_owned)).ok_or("no supported child reasoning level")?;
                        send(&mut input,json!({"type":"set_thinking_level","id":"thinking","level":effort})).await?;
                    }
                    if !prompted && value["type"]=="response" && value["id"]=="thinking" && value["success"]==true {
                        send(&mut input,json!({"type":"prompt","id":"initial","message":spec.task})).await?;
                        prompted=true;
                    }
                    if value["schema"]!=journal::SCHEMA { continue; }
                    let Ok(record)=journal::Record::from_line(&line) else {continue};
                    if record.session_id!=child {continue;}
                    canonical.apply(&record);
                    if let journal::Event::Agent{record}=&record.body {
                        if let Event::SpawnRequested{request_id,..}=&record.event {let ordinal=ordinals.len();ordinals.insert(request_id.clone(),ordinal);}
                    }
                    if replay { continue; }
                    match record.body {
                        journal::Event::Lifecycle{name,payload} if name==super::human_routes::REQUEST||name==super::human_routes::FINISH=>{
                            output.send(Update::HumanInput{child:child.clone(),attempt:attempt.clone(),payload,finished:name==super::human_routes::FINISH}).await.map_err(|_|"parent output closed")?;
                        }
                        journal::Event::Lifecycle{name,payload} if name=="agent_graph_packet"&&matches!(payload["packet"].as_str(),Some("message"|"receipt"))=>{
                            let packet=serde_json::from_value(payload).map_err(|e|e.to_string())?;
                            output.send(Update::Graph{child:child.clone(),attempt:attempt.clone(),packet}).await.map_err(|_|"parent output closed")?;
                        }
                        journal::Event::Lifecycle{name,payload} if name=="execution_approval_requested" || name=="execution_approval_resolved" => {
                            output.send(Update::Approval{child:child.clone(),attempt:attempt.clone(),payload,resolved:name=="execution_approval_resolved"}).await.map_err(|_|"parent output closed")?;
                        }
                        journal::Event::Lifecycle{name,payload} if name=="agent_descendant"=>{
                            output.send(Update::Descendant{child:child.clone(),attempt:attempt.clone(),payload}).await.map_err(|_|"parent output closed")?;
                        }
                        journal::Event::Lifecycle{name,payload} if name=="agent_task_context"=>{
                            if let Some(id)=payload["child_id"].as_str() {
                                if let Some(state)=canonical.agents.children.get(id).filter(|state|payload["attempt_id"]==state.attempt_id) {
                                    let Some(ordinal)=ordinals.get(&state.request_id).copied() else {continue};
                                    let observed=json!({"child_id":id,"parent_id":child,
                                        "address":ox_protocol::agent_address::child(&address,ordinal),
                                        "attempt_id":state.attempt_id,"status":state.status,"context":payload});
                                    output.send(Update::Descendant{child:child.clone(),attempt:attempt.clone(),payload:observed}).await.map_err(|_|"parent output closed")?;
                                }
                            }
                        }
                        journal::Event::Agent{record}=>{
                            let event=serde_json::to_value(record.event).map_err(|e|e.to_string())?;
                            if let Some(id)=event["child_id"].as_str() {
                                if let Some(state)=canonical.agents.children.get(id) {
                                    let Some(ordinal)=ordinals.get(&state.request_id).copied() else {continue};
                                    output.send(Update::Descendant{child:child.clone(),attempt:attempt.clone(),payload:json!({"child_id":id,"parent_id":child,"address":ox_protocol::agent_address::child(&address,ordinal),"attempt_id":state.attempt_id,"status":state.status})}).await.map_err(|_|"parent output closed")?;
                                }
                            }
                        }
                        journal::Event::MessageRecorded {message_id,message,metadata,..} => {
                            let text=message.content.iter().filter_map(|b|if let ox_protocol::canonical::types::Block::Text{value}=b{Some(value.as_str())}else{None}).collect::<Vec<_>>().join("");
                            if message.role==ox_protocol::canonical::types::Role::Assistant {
                                if metadata["usage"].is_object() {own_usage.insert(message_id,metadata["usage"].clone());}
                                last_model=observed_serving_model(&message,&metadata);
                                last=text.chars().take(3900).collect();
                                excerpt_truncated=text.chars().count()>3900;
                                if excerpt_truncated {last.push_str("\n[Result excerpt truncated; inspect the child session for the complete response.]");}
                            }
                            if message.role==ox_protocol::canonical::types::Role::User {
                                if let Ok(delivery)=serde_json::from_value::<super::queue::Delivery>(metadata["agent_delivery"].clone()) {
                                    if delivery.session_id==child && delivery.attempt_id==attempt && deliveries.remove(&delivery.delivery_id) {
                                        output.send(Update::Delivered{child:child.clone(),attempt:attempt.clone(),delivery:delivery.delivery_id}).await.map_err(|_|"parent output closed")?;
                                    }
                                }
                            }
                        }
                        journal::Event::Lifecycle{name,payload} if name=="agent_settled" => {
                            if let Some(error)=payload["error"].as_str() { return Err(error.to_owned()); }
                            return Ok(());
                        }
                        _=>{}
                    }
                }
            }
        }
    };
    let result=tokio::select! {
        biased;
        result=work=>result,
        error=owner.failure()=>Err(error),
    };
    let (status,result)=match result {
        Ok(())=>(Status::Completed,last),
        Err(error) if cancelled && error=="aborted"=>(Status::Cancelled,error),
        Err(error) if error=="parent shutdown"=>(Status::Interrupted,error),
        Err(error)=>(Status::Failed,error),
    };
    let _=input.shutdown().await;
    drop(input);
    let exit_code=owner.stop().await;
    drop(owner);
    if !own_usage.is_empty() {
        let usage=ox_wire::usage::totals(own_usage.values().map(|usage|(usage,true)));
        let _=output.send(Update::Usage{child:child.clone(),attempt:attempt.clone(),usage,model:last_model}).await;
    }
    if let Some(context)=context {
        let truncated=result.chars().count()>4000 || status==Status::Completed&&excerpt_truncated;
        let payload=context.observation(&child,&attempt,true,truncated,exit_code);
        let _=output.send(Update::Context{child:child.clone(),attempt:attempt.clone(),payload}).await;
    }
    let _=output.send(Update::Outcome{child,attempt,status,result:result.chars().take(4000).collect()}).await;
}

pub fn definitions(scope:&super::agent_config::Scope) -> Vec<Value> {
    let branch=|operation:&str,mut properties:Value,required:Vec<&str>|{
        properties["operation"]=json!({"type":"string","enum":[operation]});
        let mut required=required;required.push("operation");
        json!({"type":"object","properties":properties,"required":required,"additionalProperties":false})
    };
    let string=json!({"type":"string"});
    let tools=json!({"type":["string","null"],"enum":["none","read_only","inherit",null]});
    let mut choices=vec![
        branch("spawn",json!({"request_id":string,"task":string,"model":{"type":["string","null"]},
            "cwd":{"type":["string","null"],"description":"Child working directory; relative paths resolve against this agent's admitted cwd."},
            "context":{"type":"string","enum":["fresh","frozen_fork"],"description":"fresh imports no parent conversation. frozen_fork copies an immutable complete-tool-pair prefix before the unresolved spawning batch."},
            "executor":{"type":["string","null"],"enum":["subprocess","in_process",null],"description":"Optional physical placement; omitted uses agents.executor. in_process accepts only an effective none/read_only tool policy."},
            "tools":tools,
            "reasoning_effort":{"type":["string","null"],"enum":["off","minimal","low","medium","high","xhigh","max","ultra",null]},
            "max_output_tokens":{"type":["integer","null"],"minimum":1}}),vec!["request_id","task"]),
        branch("send",json!({"child_id":string,"delivery_id":string,"text":string}),vec!["child_id","delivery_id","text"]),
        branch("cancel",json!({"child_id":string,"request_id":string}),vec!["child_id","request_id"]),
        branch("wait",json!({"child_id":string,"timeout_ms":{"type":["integer","null"],"minimum":0}}),vec!["child_id"]),
        branch("list",json!({"cursor":{"type":["string","null"]}}),vec![]),
        branch("close",json!({"child_id":string}),vec!["child_id"]),
        branch("resume",json!({"child_id":string,"request_id":string,"task":string}),vec!["child_id","request_id","task"]),
        branch("post",json!({"message_id":string,"to":string,"text":string,"target_attempt":{"type":["string","null"]},"reply_to":{"type":["string","null"]}}),vec!["message_id","to","text"]),
        branch("report",json!({"message_id":string,"text":string,"to":{"type":["string","null"]},"reply_to":{"type":["string","null"]}}),vec!["message_id","text"]),
        branch("ask_parent",json!({"message_id":string,"text":string,"reply_to":{"type":["string","null"]}}),vec!["message_id","text"]),
        branch("escalate",json!({"message_id":string,"text":string,"to":{"type":["string","null"]},"reply_to":{"type":["string","null"]}}),vec!["message_id","text"]),
        branch("receive",json!({"limit":{"type":["integer","null"],"minimum":1},"timeout_ms":{"type":["integer","null"],"minimum":0}}),vec![]),
        branch("ack",json!({"delivery_keys":{"type":"array","items":{"type":"string"}}}),vec!["delivery_keys"]),
        branch("network",json!({"offset":{"type":"integer","minimum":0}}),vec![]),
    ];
    let preview_spawn=choices[0].clone();
    choices[0]["properties"]["role"]=json!({"type":"object","properties":{
        "role_id":string,"catalog_revision":string,
        "resolved_content_digest":string,"expected_effective_settings_digest":string},
        "required":["role_id","catalog_revision","resolved_content_digest","expected_effective_settings_digest"],"additionalProperties":false});
    choices.push(branch("role_catalog",json!({}),vec![]));
    choices.push(branch("role_preview",json!({"role_id":string,"spawn":preview_spawn}),vec!["role_id","spawn"]));
    vec![json!({"type":"function","function":{"name":"agent","description":format!("Manage native OX subagents and graph mail. Pass {{request: {{operation: ...}}}} with only that operation's fields. Reuse IDs only for identical requests. Receive results show this agent's own address and attempt. Current depth {}. Without a role, default tools=none. With a role, preview the exact spawn and inspect its resolved tools; inherit delegates only admitted tools. Graph post sends data, not authority, to any address of this agent tree. network at a child requests a directory page delivered through receive; explicitly ack delivery_keys after reading. Receive does not auto-run another model. Wait observes completion; close requires a terminal child.",scope.depth),
        "parameters":{"type":"object","properties":{"request":{"anyOf":choices}},"required":["request"],"additionalProperties":false}}})]
}

pub fn model_request(mut value:Value)->Result<Value,String>{
    if value.get("request").is_some(){
        let object=value.as_object_mut().ok_or("agent arguments must be an object")?;
        value=object.remove("request").expect("known request");
        if !value.is_object(){return Err("agent request must be an object".into());}
    }
    Ok(value)
}

pub fn parse(state: &super::state::AgentState, mut request: Value) -> Result<Request,String> {
    if request["operation"]=="spawn" {super::turn_budget::refuse_spawn(state)?;}
    if request["operation"]=="spawn" && request.get("role").is_none() && request.get("model").is_none() {
        if let Some((provider,id))=super::model_roles::resolve(state,"task")? {
            request["model"]=json!(format!("{provider}/{id}"));
        }
    }
    let role_spawn=if request["operation"]=="role_preview" {Some(&request["spawn"])} else if request["operation"]=="spawn"&&request.get("role").is_some(){Some(&request)}else{None};
    if role_spawn.is_some_and(|spawn|spawn.as_object().is_some_and(|fields|fields.values().any(Value::is_null))){return Err("role spawn null/reset fields are unsupported; omit inherited fields".into());}
    if let Some(address)=request["child_id"].as_str().filter(|id|id.contains('/')){
        let id=state.subagents.addresses.iter().find(|(_,value)|value.as_str()==address).map(|(id,_)|id.clone()).ok_or("address is not a directly owned child")?;
        request["child_id"]=json!(id);
    }
    if state.changing { return Err("session change in progress".into()); }
    if request["operation"]=="spawn" && request.get("role").is_none() {
        let requested:ToolPolicy=serde_json::from_value(request.get("tools").cloned().unwrap_or(json!("none"))).map_err(|e|e.to_string())?;
        request["tools"]=json!(state.effective_tool_policy().intersect(&requested));
    }
    if request["operation"]=="spawn" && request.get("role").is_none() && request.get("model").is_none() {
        if let Some(existing) = request["request_id"].as_str().and_then(|id| state.session.agent_state().requests.get(id)) {
            request["model"] = json!(existing.spec.model);
        }
    }
    if request["operation"]=="spawn" && request.get("role").is_none() && request.get("model").is_none() && state.selectable_models {
        if let Some(model)=&state.provider_model {
            if let (Some(provider),Some(id))=(model["provider"].as_str(),model["id"].as_str()) {
                request["model"]=json!(format!("{provider}/{id}"));
            }
        }
    }
    serde_json::from_value(request).map_err(|e|e.to_string())
}

pub async fn execute(state: &mut super::state::AgentState, commands: &mut mpsc::Receiver<super::types::EngineCommand>, output:&mpsc::Sender<super::types::EngineEvent>, request: Value) -> Result<Value,String> {
    let request=parse(state,request)?;
    if matches!(&request, Request::Spawn { .. } | Request::Resume { .. })
        && !state.session.active_entries().iter().any(|entry| entry["type"] == "auth_policy_change") {
        let policy=state.auth_policy.clone();
        super::settings::persist_auth_policy(state, &policy, state.auth_dispatch)?;
    }
    if let Request::Receive{limit,timeout_ms}=request {
        let wait=timeout_ms.unwrap_or(0);
        let deadline=deadline_after(wait);
        loop {
            state.subagents.drain(&mut state.session)?;
            if state.canonical_output && !super::r#loop::flush_canonical(state,commands,output).await{return Err("graph output closed".into());}
            if !state.subagents.graph.inbox.is_empty() || wait==0{return Ok(state.subagents.receive_graph(limit));}
            if state.abort||state.shutdown{return Err("graph receive interrupted".into());}
            let drain_deadline=super::drain::deadline(state);
            tokio::select! {
                _=super::drain::wait_deadline(drain_deadline)=>super::drain::poll(state),
                update=state.subagents.updates.recv()=>{if let Some(update)=update{state.subagents.apply(&mut state.session,update)?;}},
                command=commands.recv()=>super::r#loop::control(state,command),
                _=tokio::time::sleep_until(deadline)=>{let mut result=state.subagents.receive_graph(limit);result["timed_out"]=json!(true);return Ok(result);},
            }
        }
    }else if let Request::Wait{child_id,timeout_ms}=request {
        let wait=timeout_ms.unwrap_or(30000);
        let deadline=deadline_after(wait);
        loop {
            state.subagents.drain(&mut state.session)?;
            if state.canonical_output && !super::r#loop::flush_canonical(state,commands,output).await {return Err("agent output closed during wait".into());}
            if state.abort || state.shutdown {return Err("agent wait interrupted; child state retained".into());}
            let snapshot=state.subagents.snapshot(&state.session,&child_id)?;
            if state.session.agent_state().children[&child_id].status!=Status::Running {return Ok(snapshot);}
            let drain_deadline=super::drain::deadline(state);
            tokio::select! {
                _=super::drain::wait_deadline(drain_deadline)=>super::drain::poll(state),
                update=state.subagents.updates.recv()=>{
                    if let Some(update)=update{state.subagents.apply(&mut state.session,update)?;}else{return Err("agent update channel closed".into());}
                }
                command=commands.recv()=>{
                    super::r#loop::control(state,command);
                    if state.abort||state.shutdown{return Err("agent wait interrupted; child state retained".into());}
                }
                _=tokio::time::sleep_until(deadline)=>return Ok(json!({"timed_out":true,"child":snapshot})),
            }
        }
    }else{let ceiling=state.effective_tool_policy();state.subagents.request_with_context(&mut state.session,&state.cwd,request,ceiling,state.generation,&[])}
}

