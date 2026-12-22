use super::{state::AgentState,types::{EngineCommand,EngineEvent}};
use crate::ai::client::Client;
use serde_json::json;
use tokio::sync::mpsc;

pub fn enabled(state:&AgentState)->bool {
    state.prediction_enabled.unwrap_or(state.saved_defaults["predictionEnabled"]==true)
}

fn suggestion(text:&str)->Option<String> {
    let text=text.trim();
    (!text.is_empty()&&text!="__SKIP__"&&text.chars().count()<=500&&!text.chars().any(char::is_control))
        .then(||text.to_owned())
}

pub(super) async fn after_turn(state:&mut AgentState,client:&impl Client,commands:&mut mpsc::Receiver<EngineCommand>,output:&mpsc::Sender<EngineEvent>) {
    if !enabled(state)||state.child_limits.is_some()||state.shutdown||state.abort||state.running||state.changing
        ||state.pending.is_some()||state.pending_compaction.is_some()||state.drain.is_some()
        ||!state.pending_settings.is_empty()||state.pending_client.is_some()
        ||state.looping.as_ref().is_some_and(|job|job.active)
        ||state.queue.next(true).is_some()||!state.deferred_commands.is_empty(){return;}
    match commands.try_recv() {
        Ok(command)=>{state.deferred_commands.push_back(command);return;},
        Err(mpsc::error::TryRecvError::Disconnected)=>{super::r#loop::control(state,None);return;},
        Err(mpsc::error::TryRecvError::Empty)=>{},
    }
    let generation=state.generation;
    let Ok((mut request,_))=super::response::prepare_request(state,commands,output).await else{return;};
    request.session_id=Some(uuid::Uuid::new_v4().to_string());
    request.inherited_cache=state.provider_model.as_ref().and_then(|m|ox_ai::prompt_cache::InheritedCacheRoute::capture_at(
        &state.session.header,m["provider"].as_str()?,m["id"].as_str()?,state.session.last_cache_route.as_ref()));
    request.max_output_tokens=Some(256);
    request.messages.push(json!({"role":"user","content":"Suggest one likely next user message based on this conversation. Return only one line, at most 500 characters. If no useful suggestion is clear, return exactly __SKIP__. Never call tools or answer the suggestion."}));
    let (dispatch,mut receipts)=mpsc::channel(4);
    let task=crate::ai::summary::collect_with_dispatch(client,request,dispatch);tokio::pin!(task);
    let deadline=tokio::time::sleep(std::time::Duration::from_secs(15));tokio::pin!(deadline);
    let result=loop {
        if state.shutdown||state.abort||state.generation!=generation||!state.deferred_commands.is_empty()
            ||state.pending_compaction.is_some()||state.queue.next(true).is_some(){break None;}
        tokio::select! {
            result=&mut task=>break result.ok(),
            _=&mut deadline=>break None,
            Some((mut receipt,acknowledge))=receipts.recv()=>{
                receipt["purpose"]=json!("prediction");
                if super::auth_dispatch::record(state,commands,output,receipt,acknowledge).await.is_err(){break None;}
            },
            command=commands.recv()=>{
                match command {
                    Some(command @ (EngineCommand::GetState{..}|EngineCommand::Inspect{..}|EngineCommand::GetBootstrap{..}
                        |EngineCommand::GetCanonicalTarget{..}|EngineCommand::ListAdmissions{..}))=>super::r#loop::control(state,Some(command)),
                    Some(command)=>{state.deferred_commands.push_front(command);break None;},
                    None=>{super::r#loop::control(state,None);break None;},
                }
            },
        }
    };
    let Some(answer)=result else{return;};
    if let Err(error)=state.session.append("usage",json!({"purpose":"prediction","usage":answer.usage
        .unwrap_or_else(||json!({"cost":null,"costAvailable":false}))})) {
        eprintln!("prediction usage persistence failed: {error}");state.shutdown=true;return;
    }
    if let Some(text)=suggestion(&answer.text) {
        super::r#loop::emit(state,commands,output,EngineEvent::Prediction(json!({"text":text,"sessionGeneration":generation}))).await;
    }
}

