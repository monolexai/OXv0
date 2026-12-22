use super::{state::AgentState, types::EngineCommand};
use crate::{
    session::{selection, startup, tree::Session},
    Result,
};
use serde_json::Value;
use std::path::PathBuf;
use tokio::sync::oneshot;

pub struct Pending {
    pub cancelled: bool,
    pub session: Option<Session>,
    pub cwd: PathBuf,
    pub draft: Option<String>,
    pub branch: Option<crate::session::navigation::Branch>,
    pub reply: oneshot::Sender<Result<Value>>,
}

pub fn stage(state: &mut AgentState, command: EngineCommand) {
    if !state.storage_jobs.is_empty() && !state.changing && !state.subagents.active() {
        state.held_commands.push_back(command);
        return;
    }
    if state.changing || state.subagents.active() {
        match command {
            EngineCommand::NewSession { reply }
            | EngineCommand::NewSessionLinked { reply, .. }
            | EngineCommand::Fork { reply, .. }
            | EngineCommand::Navigate { reply, .. }
            | EngineCommand::Switch { reply, .. }
            | EngineCommand::Import { reply, .. } => {
                let _ = reply.send(Err("session operation or child execution in progress".into()));
            }
            _ => unreachable!("session change commands only"),
        }
        return;
    }
    let mut draft = None;
    let mut branch = None;
    let (prepared, reply) =
        match command {
            EngineCommand::Fork { entry_id, share_cache, reply } => {
                let basis = state.side_questions.basis_at(entry_id.as_deref(), state.generation)
                    .and_then(|basis| serde_json::to_value(basis).ok());
                let result =
                    crate::session::fork::create(&state.session, entry_id.as_deref(), &state.cwd, share_cache, state.provider_model.as_ref(), basis)
                        .map(|(session, text)| {
                            draft = text;
                            (Some(session), state.cwd.clone())
                        });
                (result, reply)
            }
            EngineCommand::Navigate {
                entry_id,
                label,
                reply,
            } => {
                if state.running {
                    state.deferred_commands.push_back(EngineCommand::Navigate { entry_id, label, reply });
                    return;
                }
                let result =
                    crate::session::navigation::Branch::prepare(&state.session, &entry_id, label)
                        .map(|prepared| {
                            draft = prepared.draft.clone();
                            branch = Some(prepared);
                            (None, state.cwd.clone())
                        });
                (result, reply)
            }
            command @ (EngineCommand::NewSession { .. } | EngineCommand::NewSessionLinked { .. }) => {
                let (parent_session, reply) = match command {
                    EngineCommand::NewSession { reply } => (None, reply),
                    EngineCommand::NewSessionLinked { parent_session, reply } => (Some(parent_session), reply),
                    _ => unreachable!("new session commands only"),
                };
                let launch = state.native_launch.as_ref().map(|launch| &launch["settings"])
                    .filter(|settings| settings["provider"].is_string() && settings["model"].is_string());
                let result = startup::new_path(&state.cwd)
                    .and_then(|path| match parent_session.as_deref() {
                        Some(parent) => Session::create_linked(&path, &state.cwd, parent),
                        None => Session::create(&path, &state.cwd),
                    })
                    .and_then(|mut session| {
                        if let Some(settings) = launch {
                            session.append(
                                "model_change",
                                serde_json::json!({"provider":settings["provider"],"modelId":settings["model"]}),
                            )?;
                            session.append(
                                "thinking_level_change",
                                serde_json::json!({"thinkingLevel":settings["thinking"].as_str().unwrap_or("off")}),
                            )?;
                        }
                        Ok(session)
                    })
                    .map(|session| (Some(session), state.cwd.clone()));
                (result, reply)
            }
            EngineCommand::Switch { path, cwd, reply } => {
                let result = prepare_switch(state, path, cwd);
                (result, reply)
            }
            EngineCommand::Import { path, cwd, reply } => {
                let result = selection::import(&path, cwd.as_deref()).map(|session| {
                    let cwd = PathBuf::from(session.header["cwd"].as_str().unwrap_or_default());
                    (Some(session), cwd)
                });
                (result, reply)
            }
            _ => unreachable!("session change commands only"),
        };
    match prepared {
        Ok((session, cwd)) => {
            state.pending = Some(Pending {
                session,
                cwd,
                reply,
                cancelled: false,
                draft,
                branch,
            });
            state.changing = true;
            if state.running {
                state.abort = true;
            }
        }
        Err(error) => {
            let _ = reply.send(Err(error));
        }
    }
}

fn prepare_switch(
    state: &AgentState,
    path: PathBuf,
    cwd: Option<PathBuf>,
) -> Result<(Option<Session>, PathBuf)> {
    let path = match path.to_str() {
        Some(value) if !crate::session::lookup::is_path(value) =>
            crate::session::lookup::resolve(value, &state.cwd, &startup::directory(&state.cwd)?)?,
        _ => path,
    };
    let path = if path.is_absolute() {
        path
    } else {
        state.cwd.join(path)
    };
    let cwd = cwd.map(|cwd| {
        if cwd.is_absolute() {
            cwd
        } else {
            state.cwd.join(cwd)
        }
    });
    if path.canonicalize()? == state.session.path.canonicalize()? {
        let selected = match cwd {
            Some(cwd) => selection::effective_cwd(&state.session, Some(&cwd))?,
            None => state.cwd.clone(),
        };
        return Ok((None, selected));
    }
    let session = Session::open(&path)?;
    let cwd = selection::effective_cwd(&session, cwd.as_deref())?;
    Ok((Some(session), cwd))
}
