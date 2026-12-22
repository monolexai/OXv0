use super::{
    state::AgentState,
    types::{CompactionReason, EngineCommand, EngineEvent},
};
use crate::ai::{client::Client, overflow::is_context_error};
use serde_json::Value;
use tokio::sync::mpsc;

pub async fn response(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    recovered: &mut bool,
) -> Result<Value, String> {
    let error = match super::retry::run(state, client, commands, output).await {
        Ok(message) => return Ok(message),
        Err(error) => error,
    };
    if state.abort
        || state.shutdown
        || !is_context_error(&error)
    {
        return Err(error);
    }
    if *recovered {
        return Err("The request still exceeds the context window after OX compacted it and tried again.".into());
    }
    *recovered = true;
    if super::retry::try_fallback(state,client,true)? {
        let result=super::retry::run(state,client,commands,output).await;
        if !result.as_ref().is_err_and(|error|is_context_error(error)){return result;}
    }
    if !state.compaction_settings.enabled {return Err(error);}
    if !super::auto_compaction::run_reason(
        state,
        client,
        commands,
        output,
        CompactionReason::Overflow,
        true,
    )
    .await?
    {
        return Err(error);
    }
    match super::retry::run(state, client, commands, output).await {
        Err(error) if is_context_error(&error) => {
            Err("The request still exceeds the context window after OX compacted it and tried again.".into())
        }
        result => result,
    }
}
