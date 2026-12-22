use super::{state::AgentState,types::{EngineCommand,EngineEvent},r#loop::{control,flush_canonical}};
use serde_json::{json,Value};
use tokio::sync::mpsc;

pub fn validate_configuration() -> crate::Result<()> {
    match std::env::var("OX_APPROVAL") {
        Err(std::env::VarError::NotPresent)=>Ok(()),
        Ok(value) if value=="never"=>Ok(()),
        Ok(value) if value=="ask_writes"=>{
            if crate::tools::sandbox::Policy::from_env()?==crate::tools::sandbox::Policy::Off {return Err("ask_writes requires an explicit OX_SANDBOX policy".into());}
            Ok(())
        }
        _=>Err("OX_APPROVAL must be never or ask_writes".into()),
    }
}

pub async fn admit(state:&mut AgentState,commands:&mut mpsc::Receiver<EngineCommand>,output:&mpsc::Sender<EngineEvent>,name:&str,args:&Value) -> Result<String,String> {
    let policy=crate::tools::sandbox::Policy::from_env().map_err(|e|e.to_string())?;
    let id=uuid::Uuid::new_v4().to_string();
    if policy==crate::tools::sandbox::Policy::Off {return Ok(id);}
    let ask=!state.direct_bash && std::env::var("OX_APPROVAL").as_deref()==Ok("ask_writes") && !matches!(name,"read"|"read_tool_result"|"ls"|"find"|"grep");
    let generation=state.generation;
    let payload=json!({"schema":"ox.execution.v1","id":id,"tool":name,"arguments":args,"cwd":state.cwd,"sandbox":policy.name(),"session_generation":generation});
    if ask {
        state.pending_approval=Some((id.clone(),None));
        if let Err(error)=state.session.record_execution("execution_approval_requested",payload.clone()) {state.pending_approval=None;return Err(error.to_string());}
        let mut delivered=flush_canonical(state,commands,output).await;
        let deadline=tokio::time::Instant::now()+std::time::Duration::from_secs(120);
        while delivered && !state.abort && !state.shutdown && state.generation==generation
            && state.pending_approval.as_ref().is_some_and(|p|p.1.is_none()) {
            let drain_deadline=super::drain::deadline(state);
            tokio::select! {
                _=super::drain::wait_deadline(drain_deadline)=>super::drain::poll(state),
                command=commands.recv()=>{control(state,command);delivered=flush_canonical(state,commands,output).await;},
                update=state.subagents.updates.recv()=>{
                    if let Some(update)=update {
                        state.subagents.apply(&mut state.session,update)?;
                        delivered=flush_canonical(state,commands,output).await;
                    }
                }
                _=tokio::time::sleep_until(deadline)=>{delivered=false;},
            }
        }
        let allow=delivered && !state.abort && !state.shutdown && state.generation==generation && state.pending_approval.take().is_some_and(|p|p.1==Some(true));
        state.pending_approval=None;
        state.session.record_execution("execution_approval_resolved",json!({"schema":"ox.execution.v1","id":id,"allowed":allow})).map_err(|e|e.to_string())?;
        if !allow {let _=flush_canonical(state,commands,output).await;return Err("execution approval denied, cancelled or expired".into());}
    }
    state.session.record_execution("execution_admitted",payload).map_err(|e|e.to_string())?;
    if !flush_canonical(state,commands,output).await || state.abort || state.shutdown {return Err("execution admission interrupted".into());}
    Ok(id)
}

pub fn decide(state:&mut AgentState,id:&str,allow:bool)->Result<Value,String>{
    if !state.pending_approval.as_ref().is_some_and(|p|p.0==id) {
        return state.subagents.decide_approval(&mut state.session,id,allow);
    }
    let pending=state.pending_approval.as_mut().ok_or("no pending approval")?;
    if pending.0!=id || pending.1.is_some(){return Err("stale, duplicate or foreign approval".into());}
    pending.1=Some(allow);
    Ok(json!({"accepted":true,"id":id}))
}
