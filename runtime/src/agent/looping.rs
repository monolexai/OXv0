use super::{state::AgentState,types::{EngineCommand,EngineEvent}};
use serde::{Deserialize,Serialize};
use serde_json::{json,Value};
use std::time::{Duration,Instant};
use tokio::sync::mpsc;

#[derive(Clone,Debug,Serialize,Deserialize)]
#[serde(rename_all="camelCase")]
pub struct Config {
    pub count:Option<u32>,
    pub duration_seconds:Option<u64>,
    pub condition:Option<Condition>,
}
#[derive(Clone,Debug,Serialize,Deserialize)]
pub struct Condition {pub mode:ConditionMode,pub command:String}
#[derive(Clone,Copy,Debug,Serialize,Deserialize)]
#[serde(rename_all="snake_case")]
pub enum ConditionMode {While,Until}
impl Config {
    fn validate(&self)->Result<(),String> {
        if self.condition.as_ref().is_some_and(|condition|condition.command.trim().is_empty()||condition.command.len()>16*1024){return Err("loop condition must contain 1..16384 bytes".into());}
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct State {
    id:String,config:Config,generation:u64,started:Instant,not_before:Instant,
    prompt:String,resources:super::resources::Accepted,
    pub(crate) active:bool,
    iterations:u32,last_admission:Option<String>,reason:Option<String>,failed:bool,
}

pub fn snapshot(state:&AgentState)->Value {
    match state.looping.as_ref().filter(|job|job.generation==state.generation) {
        Some(job)=>json!({"id":job.id,"active":job.active,"iterations":job.iterations,
            "count":job.config.count,"durationSeconds":job.config.duration_seconds,
            "elapsedSeconds":job.started.elapsed().as_secs(),"condition":job.config.condition,
            "reason":job.reason,"failed":job.failed,"checking":state.loop_condition_running,
            "sessionGeneration":state.generation,"revision":state.loop_revision}),
        None=>json!({"active":false,"sessionGeneration":state.generation,"revision":state.loop_revision}),
    }
}

pub fn command(state:&mut AgentState,operation:&str,config:Option<Config>)->Result<Value,String> {
    if operation=="status" {return Ok(snapshot(state));}
    if operation=="stop" {stop(state,"stopped by operator",false)?;return Ok(snapshot(state));}
    if operation!="start" {return Err("loop action must be start, stop or status".into());}
    if state.child_limits.is_some()||state.shutdown||state.loop_custody_uncertain {
        return Err("loop requires an available root session outside plan review".into());
    }
    if state.looping.as_ref().is_some_and(|job|job.active&&job.generation==state.generation){return Err("a loop is already active; stop it before replacing it".into());}
    let config=config.ok_or("loop configuration required")?;config.validate()?;
    if !state.session.active_messages().iter().any(|message|message["role"]=="user") {
        return Err("start a task before enabling its continuation loop".into());
    }
    let prompt="Continue the current task, following its existing instructions and constraints.".to_owned();
    let resources=super::admission::running_resources(state).cloned().map(Ok)
        .unwrap_or_else(||super::resources::capture(state))?;
    let id=uuid::Uuid::new_v4().to_string();
    state.session.record_execution("loop_configured",json!({"id":id,"config":config,"sessionGeneration":state.generation}))
        .map_err(|error|error.to_string())?;
    state.looping=Some(State{id,config,generation:state.generation,started:Instant::now(),not_before:Instant::now(),
        prompt,resources,active:true,iterations:0,last_admission:None,reason:None,failed:false});
    state.loop_revision=state.loop_revision.wrapping_add(1);
    state.loop_update_pending=true;
    Ok(snapshot(state))
}

fn stop(state:&mut AgentState,reason:&str,failed:bool)->Result<(),String> {
    stop_with_queue(state,reason,failed,true)
}

fn stop_with_queue(state:&mut AgentState,reason:&str,failed:bool,cancel_queued:bool)->Result<(),String> {
    let Some(job)=state.looping.as_mut().filter(|job|job.active) else{return Ok(());};
    job.active=false;job.reason=Some(reason.into());job.failed=failed;
    let (id,admission,generation)=(job.id.clone(),job.last_admission.clone(),job.generation);
    state.loop_update_pending=true;
    state.loop_revision=state.loop_revision.wrapping_add(1);
    if generation!=state.generation {return Ok(());}
    if let Some(admission)=admission.filter(|_|cancel_queued) {
        if super::admission::query(state,&admission).ok().is_some_and(|receipt|matches!(receipt["state"].as_str(),Some("queued"|"paused"))) {
            super::admission::change(state,&admission,super::admission::Action::Cancel)?;
        }
    }
    state.session.record_execution("loop_stopped",json!({"id":id,"reason":reason,"failed":failed})).map_err(|error|error.to_string())
}

pub(super) fn before_command(state:&mut AgentState,command:&EngineCommand) {
    if matches!(command,EngineCommand::AdmitPrompt{session_id,..} if state.session.header["id"]!=*session_id)
        ||matches!(command,EngineCommand::ExternalPrompt{prompt,..} if state.session.header["id"]!=prompt.origin.session_id)
        ||matches!(command,EngineCommand::SubmitQueued{generation,..} if *generation!=state.generation)
        ||matches!(command,EngineCommand::EnqueueImages{generation:Some(generation),..} if *generation!=state.generation)
        ||matches!(command,EngineCommand::Stop{expected:Some(expected),..}|EngineCommand::Plan{expected:Some(expected),..} if !expected.matches(&state.observation.borrow())) {return;}
    let stops=matches!(command,EngineCommand::Prompt{..}|EngineCommand::RpcPrompt{..}|EngineCommand::AdmitPrompt{..}
        |EngineCommand::ExternalPrompt{..}|EngineCommand::SubmitQueued{..}|EngineCommand::Enqueue{..}|EngineCommand::EnqueueImages{..}
        |EngineCommand::ClearQueue{..}|EngineCommand::Bash{..}|EngineCommand::Abort{..}|EngineCommand::Shutdown|EngineCommand::Stop{..}
        |EngineCommand::NewSession{..}|EngineCommand::NewSessionLinked{..}|EngineCommand::Switch{..}|EngineCommand::Fork{..}
        |EngineCommand::Navigate{..}|EngineCommand::NavigateSummary{..}|EngineCommand::Handoff{..}|EngineCommand::Rewind{..})
        ||matches!(command,EngineCommand::Plan{operation,..} if operation!="status");
    if stops {if let Err(error)=stop(state,"operator input changed the continuation",false){eprintln!("loop stop persistence failed: {error}");state.shutdown=true;}}
}

pub(super) fn draining(state:&mut AgentState) {
    if let Err(error)=stop_with_queue(state,"runtime draining",false,false){eprintln!("loop drain persistence failed: {error}");state.shutdown=true;}
}

pub(super) fn settled(state:&mut AgentState,complete:bool) {
    if !complete {if let Err(error)=stop(state,"turn did not complete successfully",true){eprintln!("loop settlement failed: {error}");state.shutdown=true;}}
}

pub(super) fn wake(state:&AgentState)->Option<tokio::time::Instant> {
    (state.loop_update_pending||state.loop_custody_uncertain||state.looping.as_ref().is_some_and(|job|job.active))
        .then(||tokio::time::Instant::now()+Duration::from_millis(200))
}

fn limit(job:&State)->Option<&'static str> {
    if job.config.count.is_some_and(|count|job.iterations>=count){Some("count limit reached")}
    else if job.config.duration_seconds.is_some_and(|seconds|job.started.elapsed()>=Duration::from_secs(seconds)){Some("duration limit reached")}
    else {None}
}

pub(super) async fn tick(state:&mut AgentState,commands:&mut mpsc::Receiver<EngineCommand>,output:&mpsc::Sender<EngineEvent>) {
    if state.loop_custody_uncertain&&crate::tools::process_group::custody_pending()==0 {state.loop_custody_uncertain=false;}
    if let Some(job)=state.looping.as_ref().filter(|job|job.active).cloned() {
        if job.generation!=state.generation {state.looping=None;state.loop_update_pending=true;}
        else if let Some(reason)=limit(&job) {if let Err(error)=stop_with_queue(state,reason,false,false){eprintln!("loop limit persistence failed: {error}");state.shutdown=true;}}
        else if !state.running&&!state.direct_bash&&!state.compacting&&!state.changing&&!state.shutdown&&state.drain.is_none()
            &&!state.plan_mode&&!state.subagents.active()&&!super::image_admission::busy(state)
            &&state.pending.is_none()&&state.pending_compaction.is_none()&&state.deferred_commands.is_empty()
            &&state.queue.pending(ox_queue::Kind::FollowUp)==0&&Instant::now()>=job.not_before {
            match commands.try_recv() {
                Ok(command)=>{state.deferred_commands.push_back(command);return;},
                Err(mpsc::error::TryRecvError::Disconnected)=>{super::r#loop::control(state,None);return;},
                Err(mpsc::error::TryRecvError::Empty)=>{},
            }
            let proceed=if let Some(condition)=&job.config.condition {
                match check_condition(state,commands,condition,Duration::from_secs(5)).await {
                    Ok(proceed)=>proceed,
                    Err(error)=>{if let Err(error)=stop(state,&error,true){eprintln!("loop condition persistence failed: {error}");state.shutdown=true;}false},
                }
            } else {true};
            if !proceed {
                if let Err(error)=stop(state,"condition stopped the loop",false){eprintln!("loop stop persistence failed: {error}");state.shutdown=true;}
            } else if let Some(reason)=limit(&job) {
                if let Err(error)=stop_with_queue(state,reason,false,false){eprintln!("loop elapsed limit persistence failed: {error}");state.shutdown=true;}
            } else if !state.shutdown&&state.deferred_commands.is_empty() {
                let id=uuid::Uuid::new_v4().to_string();
                let origin=ox_protocol::prompt::PromptOrigin{message_id:id.clone(),sender_kind:ox_protocol::prompt::SenderKind::Agent,
                    sender_id:format!("loop:{}",job.id),session_id:state.session.header["id"].as_str().unwrap_or("").into()};
                match super::admission::admit_loop(state,id.clone(),job.prompt.clone(),origin,job.resources.clone()) {
                    Ok(_)=>{
                        if let Some(active)=state.looping.as_mut(){active.iterations+=1;active.last_admission=Some(id.clone());active.not_before=Instant::now()+Duration::from_millis(250);}
                        state.loop_revision=state.loop_revision.wrapping_add(1);
                        if let Err(error)=state.session.record_execution("loop_iteration",json!({"id":job.id,"iteration":job.iterations+1,"admissionId":id})) {
                            eprintln!("loop iteration persistence failed: {error}");state.shutdown=true;
                        }
                        state.loop_update_pending=true;
                    },
                    Err(error)=>{if let Err(error)=stop(state,&format!("continuation refused: {error}"),true){eprintln!("loop admission persistence failed: {error}");state.shutdown=true;}},
                }
            }
        }
    }
    if state.loop_update_pending&&!state.shutdown {
        state.loop_update_pending=false;
        let value=snapshot(state);
        super::r#loop::emit(state,commands,output,EngineEvent::LoopState(value)).await;
    }
}

async fn check_condition(state:&mut AgentState,commands:&mut mpsc::Receiver<EngineCommand>,condition:&Condition,timeout:Duration)->Result<bool,String> {
    use std::process::Stdio;
    let mut command=if cfg!(windows) {
        let mut command=tokio::process::Command::new("cmd.exe");command.args(["/D","/S","/C",&condition.command]);command
    } else {
        let mut command=tokio::process::Command::new("/bin/sh");command.args(["-c",&condition.command]);command
    };
    command.current_dir(&state.cwd).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).env_remove("ENV").env_remove("BASH_ENV");
    let mut child=crate::tools::process_group::ToolProcess::spawn(&mut command).map_err(|error|format!("loop condition could not start: {error}"))?;
    state.loop_condition_running=true;
    let deadline=tokio::time::sleep(timeout);tokio::pin!(deadline);
    let result=loop {
        tokio::select! {
            result=child.wait()=>break result.map_err(|error|format!("loop condition cleanup failed: {error}")),
            _=&mut deadline=>break Err("loop condition timed out".into()),
            command=commands.recv()=>match command {
                Some(command @ (EngineCommand::GetState{..}|EngineCommand::Inspect{..}|EngineCommand::GetBootstrap{..}|EngineCommand::GetCanonicalTarget{..}
                    |EngineCommand::ListAdmissions{..}|EngineCommand::GetEntries{..}|EngineCommand::GetSkills{..}|EngineCommand::GetTemplates{..}|EngineCommand::GetCommands{..}
                    |EngineCommand::Admission{action:super::admission::Action::Read,..}))=>super::r#loop::control(state,Some(command)),
                Some(EngineCommand::Loop{operation,config,expected,reply}) if operation=="status"||!expected.matches(&state.observation.borrow())=>
                    super::r#loop::control(state,Some(EngineCommand::Loop{operation,config,expected,reply})),
                Some(command)=>{state.deferred_commands.push_front(command);break Err("loop condition interrupted by operator control".into());},
                None=>{super::r#loop::control(state,None);break Err("loop condition owner closed".into());},
            },
        }
    };
    state.loop_condition_running=false;
    if result.is_err(){state.loop_custody_uncertain|=child.terminate().await.custody_uncertain;}
    match result?.code() {
        Some(0)=>Ok(matches!(condition.mode,ConditionMode::While)),
        Some(1)=>Ok(matches!(condition.mode,ConditionMode::Until)),
        code=>Err(format!("loop condition stopped with unexpected exit {code:?}")),
    }
}

