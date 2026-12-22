use super::{state::AgentState,types::{EngineCommand,EngineEvent,CompactionReason}};
use crate::ai::client::Client;
use tokio::sync::{mpsc,oneshot};
use serde_json::Value;

pub async fn run(state:&mut AgentState,client:&impl Client,commands:&mut mpsc::Receiver<EngineCommand>,
    output:&mpsc::Sender<EngineEvent>,provider:String,id:String,reply:oneshot::Sender<Result<Value,String>>) {
    let result=async {
        let selected=client.select(&provider,&id)?;
        let window=selected.model().and_then(|model|model["contextWindow"].as_u64());
        let context=crate::session::compaction::tokens::current(&state.session.active_entries(),&state.context_messages());
        let generation=state.generation;
        if window.is_some_and(|window|context>window) {
            state.running=true;state.abort=false;
            let compacted=super::auto_compaction::run_reason_with_model_role(state,client,commands,output,CompactionReason::Manual,false,false).await;
            state.running=false;
            if state.abort||state.shutdown||state.pending.is_some()||state.generation!=generation {
                return Err("model change cancelled; original model retained".into());
            }
            compacted?;
        }
        super::settings::apply(state,super::settings::Change::Model{provider,id},false)
    }.await;
    let _=reply.send(result);
}
