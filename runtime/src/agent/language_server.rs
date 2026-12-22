use super::state::AgentState;
use ox_protocol::ui::LanguageServerAction;
use serde_json::{json, Value};

pub(super) fn command(state: &mut AgentState, action: LanguageServerAction) -> Result<Value, String> {
    let configured = || state.resources.as_ref().ok_or_else(|| "language-server configuration owner unavailable".to_owned())
        .and_then(|resources| crate::tools::lsp::configured(&resources.agent_dir));
    match action {
        LanguageServerAction::Status { operation_id: Some(operation) } => state.language_servers.operation(&operation)
            .map(|status| json!({"operation":status})).ok_or_else(|| "language-server operation was not observed".into()),
        LanguageServerAction::Status { operation_id: None } => {
            let (servers, error) = match configured() { Ok(servers) => (servers, None), Err(error) => (Vec::new(), Some(error)) };
            let configured: Vec<_> = servers.iter().map(|server| json!({"id":server.id,"program":server.program,
                "languageId":server.language_id,"extensions":server.extensions,"argumentCount":server.args.len()})).collect();
            Ok(json!({"configured":configured,"servers":state.language_servers.statuses(),"configurationError":error}))
        }
        LanguageServerAction::Start { server_id, operation_id } => {
            if state.shutdown || state.child_limits.is_some() {
                return Err("language-server start requires a current root workspace".into());
            }
            let config = configured()?.into_iter().find(|server| server.id == server_id).ok_or("language-server id is not configured")?;
            if state.language_servers.operation(&operation_id).is_none() {
                state.session.record_execution("language_server_start_reserved", json!({"schema":"ox.language-server-control.v1",
                    "operationId":operation_id,"serverId":server_id,"sessionGeneration":state.generation,"cwd":state.cwd}))
                    .map_err(|error| error.to_string())?;
            }
            state.language_servers.start(&operation_id, config, &state.cwd).map(|status| json!(status))
        }
        LanguageServerAction::Stop { server_id, epoch } => {
            let status = state.language_servers.statuses().into_iter().find(|status| status.server == server_id)
                .ok_or("language-server id is not owned")?;
            if status.epoch != epoch { return Err("stale language-server epoch".into()); }
            state.session.record_execution("language_server_stop_requested", json!({"schema":"ox.language-server-control.v1",
                "serverId":server_id,"epoch":epoch,"sessionGeneration":state.generation})).map_err(|error| error.to_string())?;
            state.language_servers.stop(&server_id, &epoch).map(|status| json!(status))
        }
    }
}
