use super::{r#loop::flush_canonical, state::AgentState, types::{EngineCommand, EngineEvent}};
use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

pub(super) async fn record(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    mut receipt: Value,
    acknowledge: oneshot::Sender<Result<(), String>>,
) -> Result<(), String> {
    if !receipt.is_object() {
        let error = "invalid authentication dispatch receipt".to_owned();
        let _ = acknowledge.send(Err(error.clone()));
        return Err(error);
    }
    receipt["sessionId"] = state.session.header["id"].clone();
    receipt["sessionGeneration"] = serde_json::json!(state.generation);
    receipt["runtimeInstanceId"] = serde_json::json!(super::identity::runtime().instance_id);
    receipt["activeAdmissions"] = state.admissions.active_links();
    let kind = if receipt["eventKind"].as_str() == Some("auth_fallback") {
        "auth_fallback"
    } else {
        "auth_dispatch"
    };
    let result = if state.abort || state.shutdown {
        Err("auth dispatch cancelled before request".to_owned())
    } else {
        state.session.record_execution(kind, receipt).map(|_| ()).map_err(|e| e.to_string())
    };
    let result = match result {
        Ok(()) if flush_canonical(state, commands, output).await && !state.abort && !state.shutdown => Ok(()),
        Ok(()) => Err("auth dispatch output closed or request cancelled".into()),
        Err(error) => Err(error),
    };
    let _ = acknowledge.send(result.clone());
    result
}
