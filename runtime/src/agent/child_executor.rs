use super::{agent_config::{Executor,Scope},state::AgentState};
use crate::{ai,session::tree::Session,tools::process_group::ProcessGroup};
use ox_protocol::canonical::agents::{Limits,ToolPolicy};
use serde_json::json;
use std::{future::Future,path::Path,pin::Pin,process::Stdio,time::Duration};
use tokio::{io::{AsyncRead,AsyncWrite},process::Child,sync::mpsc,task::JoinHandle};

pub(crate) type Input=Box<dyn AsyncWrite+Unpin+Send>;
pub(crate) type Output=Box<dyn AsyncRead+Unpin+Send>;

pub(crate) struct Execution {
    pub input:Input,
    pub output:Output,
    pub owner:Owner,
}

pub(crate) enum Owner {
    Subprocess {child:Child,_group:Option<ProcessGroup>},
    InProcess(Option<JoinHandle<()>>,std::sync::Arc<super::blocking::Scope>),
}

impl Drop for Owner {
    fn drop(&mut self){
        if let Self::InProcess(Some(task),_)=self {task.abort();}
    }
}
impl Owner {
    pub fn pid(&self)->Option<u32>{match self{Self::Subprocess{child,..}=>child.id(),Self::InProcess(_,_)=>None}}
    pub fn execution_pid(&self)->Option<u32>{match self{Self::InProcess(_,_)=>Some(std::process::id()),_=>self.pid()}}
    pub fn executor(&self)->Executor {match self{Self::Subprocess{..}=>Executor::Subprocess,Self::InProcess(_,_)=>Executor::InProcess}}
    pub async fn failure(&mut self)->String {
        if let Self::InProcess(task,_)=self {
            if let Some(running)=task.as_mut(){
                let result=running.await;
                *task=None;
                if let Err(error)=result{return format!("embedded child stopped before settlement: {error}");}
            }
        }
        std::future::pending().await
    }
    pub async fn stop(&mut self)->Option<i32>{
        match self {
            Self::Subprocess{child,..}=>{
                match tokio::time::timeout(Duration::from_secs(2),child.wait()).await {
                    Ok(Ok(status))=>status.code(),
                    Ok(Err(_))=>None,
                    Err(_)=>{
                        if child.kill().await.is_ok(){child.try_wait().ok().flatten().and_then(|status|status.code())}
                        else {None}
                    },
                }
            }
            Self::InProcess(task,blocking)=>{
                if let Some(running)=task.as_mut(){
                    if tokio::time::timeout(Duration::from_secs(2),&mut *running).await.is_err(){
                        running.abort();let _=running.await;
                    }
                }
                *task=None;
                blocking.drained().await;
                None
            }
        }
    }
}

pub fn configure(state:&mut AgentState,scope:Scope,executor:Executor)->crate::Result<()> {
    state.canonical_output=true;
    state.session.record_execution("agent_configuration",serde_json::to_value(&scope)?)?;
    state.session.record_execution("agent_executor",json!({
        "executor":executor,"execution_pid":std::process::id(),"attempt_id":scope.attempt
    }))?;
    state.subagents.scope=scope;
    state.subagents.executor=executor;
    Ok(())
}

pub(crate) fn validate(executor:Executor,limits:&Limits)->Result<(),String>{
    if executor==Executor::InProcess && limits.tools==ToolPolicy::Inherit {
        return Err("in_process executor currently supports only tools=none or read_only".into());
    }
    Ok(())
}

pub(crate) fn launch(path:&Path,cwd:&Path,limits:&Limits,scope:&Scope,executor:Executor,new_group:bool)->Result<Execution,String>{
    validate(executor,limits)?;
    match executor {
        Executor::Subprocess=>{
            let mut command=tokio::process::Command::new(std::env::current_exe().map_err(|e|e.to_string())?);
            if new_group{ProcessGroup::configure(&mut command);}
            let mut child=command.arg("rpc").arg("--session").arg(path).current_dir(cwd)
                .env("OX_CHILD_LIMITS",serde_json::to_string(limits).map_err(|e|e.to_string())?)
                .env("OX_AGENT_SCOPE",serde_json::to_string(scope).map_err(|e|e.to_string())?)
                .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit())
                .kill_on_drop(true).spawn().map_err(|e|e.to_string())?;
            let group=if new_group{Some(ProcessGroup::new(&child).map_err(|e|e.to_string())?)}else{None};
            let input=Box::new(child.stdin.take().ok_or("child stdin missing")?);
            let output=Box::new(child.stdout.take().ok_or("child stdout missing")?);
            Ok(Execution{input,output,owner:Owner::Subprocess{child,_group:group}})
        }
        Executor::InProcess=>{
            super::execution::validate_configuration().map_err(|e|e.to_string())?;
            let (state,client)=super::child_bootstrap::bootstrap_child(Session::open(path).map_err(|e|e.to_string())?, limits, scope.clone(), Executor::InProcess)?;
            let (parent,child)=tokio::io::duplex(64*1024);
            let (output,input)=tokio::io::split(parent);
            let blocking=std::sync::Arc::new(super::blocking::Scope::default());
            let task=tokio::spawn(super::blocking::within(blocking.clone(),run_embedded(state,client,child)));
            Ok(Execution{input:Box::new(input),output:Box::new(output),owner:Owner::InProcess(Some(task),blocking)})
        }
    }
}

fn run_embedded(state:AgentState,client:Box<dyn ai::client::Client>,stream:tokio::io::DuplexStream)
    ->Pin<Box<dyn Future<Output=()>+Send>> {
    Box::pin(async move {
        let session_id=state.session.header["id"].as_str().unwrap_or_default().to_owned();
        let cwd=state.cwd.to_string_lossy().into_owned();
        let(commands,input)=mpsc::channel(super::r#loop::CAPACITY);
        let(output,events)=mpsc::channel(super::r#loop::CAPACITY);
        let(read,write)=tokio::io::split(stream);
        let _=tokio::join!(super::r#loop::run(state,client,input,output),
            crate::tui_bridge::framing::serve(read,write,commands,events,session_id,cwd));
    })
}

