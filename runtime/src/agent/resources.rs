use super::{r#loop::control, state::AgentState, types::EngineCommand};
use tokio::sync::mpsc;

static WORKERS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(8);

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct Accepted {
    version: u32,
    cwd: std::path::PathBuf,
    system: Option<String>,
}
impl Accepted {
    fn validate(&self) -> Result<(), String> {
        if self.cwd.to_string_lossy().len() > 4096
            || self.system.as_ref().is_some_and(|text| text.len() > 2 * 1024 * 1024) {
            return Err("invalid or oversized accepted resource snapshot".into());
        }
        Ok(())
    }
}

pub(super) fn capture(state: &AgentState) -> Result<Accepted, String> {
    let system = if let Some(prepared) = &state.child_bootstrap {
        prepared.data.system_prompt.clone()
    } else if let Some(config) = &state.resources {
        let files = crate::resources::load(&state.cwd, config)?;
        crate::resources::system::compose_with_skill_paths(&state.cwd, config, &files, &state.skill_paths)?
    } else { None };
    let accepted = Accepted { version: 1, cwd: state.cwd.clone(), system };
    accepted.validate()?;
    Ok(accepted)
}

pub fn commands(state: &mut AgentState, reply: tokio::sync::oneshot::Sender<Result<serde_json::Value, String>>) {
    let Some(config) = state.resources.clone() else {
        let _ = reply.send(Err("resource configuration unavailable".into()));
        return;
    };
    let cwd = state.cwd.clone();
    let template_paths = state.template_paths.clone();
    let skill_paths = state.skill_paths.clone();
    let generation = state.generation;
    let outstanding = super::blocking::track();
    state.storage_jobs.spawn(async move {
        let Ok(permit) = WORKERS.acquire().await else {
            let _ = reply.send(Err("resource workers closed".into()));
            return;
        };
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _outstanding = outstanding;
            let templates = crate::resources::templates::load(&cwd, &config, &template_paths)?;
            let resolved = crate::resources::skills::resolve_paths(&cwd, &skill_paths)?;
            let skills = crate::resources::skills::load(&cwd, &config, &resolved)?;
            let source_info = |path: &std::path::Path| {
                let user_portable = ox_protocol::paths::home_directory()
                    .is_some_and(|home| path.starts_with(home.join(".agents/skills")));
                let project_portable = cwd.ancestors().any(|directory| path.starts_with(directory.join(".agents/skills")));
                let scope = if path.starts_with(&config.agent_dir) || user_portable { "user" }
                    else if project_portable || path.starts_with(cwd.join(".ox")) { "project" }
                    else { "temporary" };
                serde_json::json!({"path":path,"source":"native","scope":scope,"origin":"top-level","baseDir":path.parent()})
            };
            let mut commands = Vec::with_capacity(templates.templates.len() + skills.skills.len());
            for template in templates.templates {
                commands.push(serde_json::json!({"name":template.name,"description":template.description,
                    "source":"prompt","sourceInfo":source_info(&template.file_path)}));
            }
            for skill in skills.skills {
                commands.push(serde_json::json!({"name":format!("skill:{}",skill.name),"description":skill.description,
                    "source":"skill","sourceInfo":source_info(&skill.file_path)}));
            }
            Ok(serde_json::json!({"commands":commands,"sessionGeneration":generation,
                "diagnostics":{"templates":templates.diagnostics,"skills":skills.diagnostics}}))
        }).await.map_err(|error| error.to_string()).and_then(|result| result);
        let _ = reply.send(result);
    });
}

pub fn catalog(state: &mut AgentState, reply: tokio::sync::oneshot::Sender<Result<serde_json::Value, String>>, templates: bool) {
    let Some(config) = state.resources.clone() else {
        let _ = reply.send(Err("resource configuration unavailable".into()));
        return;
    };
    let cwd = state.cwd.clone();
    let paths = if templates {state.template_paths.clone()} else {state.skill_paths.clone()};
    let generation = state.generation;
    let outstanding=super::blocking::track();
    state.storage_jobs.spawn(async move {
        let Ok(permit) = WORKERS.acquire().await else {
            let _ = reply.send(Err("resource workers closed".into()));
            return;
        };
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _outstanding=outstanding;
            let mut data = if templates {
                serde_json::to_value(crate::resources::templates::load(&cwd, &config, &paths)?)
            } else {
                let resolved = crate::resources::skills::resolve_paths(&cwd, &paths)?;
                serde_json::to_value(crate::resources::skills::load(&cwd, &config, &resolved)?)
            }.map_err(|e| e.to_string())?;
            data["sessionGeneration"] = serde_json::json!(generation);
            data[if templates {"templatePaths"} else {"skillPaths"}] = serde_json::json!(paths);
            Ok(data)
        }).await.map_err(|e| e.to_string()).and_then(|result| result);
        let _ = reply.send(result);
    });
}

pub async fn prompt(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output:&mpsc::Sender<super::types::EngineEvent>,
) -> Result<Option<String>, String> {
    if let Some(accepted) = super::admission::running_resources(state) {
        return Ok(accepted.system.clone());
    }
    if let Some(prepared) = &state.child_bootstrap {
        return Ok(prepared.data.system_prompt.clone());
    }
    let Some(config) = state.resources.clone() else {
        return Ok(None);
    };
    let cwd = state.cwd.clone();
    let paths = state.skill_paths.clone();
    let task = async move {
        let permit = WORKERS.acquire().await.map_err(|_| "resource workers closed".to_owned())?;
        let outstanding=super::blocking::track();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _outstanding=outstanding;
            let files = crate::resources::load(&cwd, &config)?;
            crate::resources::system::compose_with_skill_paths(&cwd, &config, &files, &paths)
        }).await.map_err(|error| error.to_string())?
    };
    tokio::pin!(task);
    loop {
        if state.abort || state.shutdown {
            return Err("aborted".into());
        }
        tokio::select! {
            result = &mut task => return result,
            command = commands.recv() => {control(state, command);if !super::r#loop::flush_canonical(state,commands,output).await{return Err("resource output closed".into());}},
            update=state.subagents.updates.recv()=>{if let Some(update)=update{state.subagents.apply(&mut state.session,update)?;if !super::r#loop::flush_canonical(state,commands,output).await{return Err("resource output closed".into());}}},
        }
    }
}
