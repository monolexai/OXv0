use super::{agent_config::{Executor, Scope}, state::AgentState};
use crate::{ai::{self, client::Client}, session::{tree::Session, child_context::Snapshot}};
pub use crate::session::child_context::ChildContextMode;
use ox_protocol::canonical::{agents::{Limits, SpawnSpec, ToolPolicy}, journal::{Event, Record}};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{path::{Path, PathBuf}, sync::Arc};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildInputRequest {
    #[serde(default)] pub cwd: Option<PathBuf>,
    #[serde(default)] pub context: ChildContextMode,
    #[serde(default, skip_serializing_if = "Option::is_none")] pub role: Option<crate::resources::roles::Selection>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Root {
    pub path: PathBuf,
    #[serde(default)]
    device: u64,
    #[serde(default)]
    inode: u64,
}

impl Root {
    pub fn admit(parent_cwd: &Path, requested: Option<&Path>) -> Result<Self, String> {
        let candidate = requested.map_or_else(|| parent_cwd.to_owned(), |path| parent_cwd.join(path));
        let path = candidate.canonicalize().map_err(|error| format!("child cwd: {error}"))?;
        let (device, inode) = identity(&path);
        Ok(Self { path, device, inode })
    }
}

#[cfg(unix)]
fn identity(path: &Path) -> (u64, u64) {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).map(|metadata| (metadata.dev(), metadata.ino())).unwrap_or_default()
}

#[cfg(not(unix))]
fn identity(_: &Path) -> (u64, u64) { (0, 0) }

#[derive(Clone, Serialize, Deserialize)]
pub struct Data {
    pub version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")] pub role: Option<crate::resources::roles::AcceptedRole>,
    pub child_id: String,
    pub parent_id: String,
    pub parent_address: String,
    pub parent_attempt: String,
    pub parent_generation: u64,
    pub request: ChildInputRequest,
    pub root: Root,
    pub scope: Scope,
    pub limits: Limits,
    pub model: Value,
    pub provider: Value,
    pub auth_owner: PathBuf,
    #[serde(default, skip_serializing_if = "default_account_policy")]
    pub account_policy: ai::auth_policy::AccountPolicy,
    #[serde(default, skip_serializing_if = "default_dispatch_policy")]
    pub auth_dispatch: ai::auth_policy::DispatchPolicy,
    pub inputs: ai::catalog::Inputs,
    pub context: Snapshot,
    pub system_prompt: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PreparedChild { pub data: Data, pub digest: String }

fn default_account_policy(policy: &ai::auth_policy::AccountPolicy) -> bool {
    *policy == ai::auth_policy::AccountPolicy::default()
}
fn default_dispatch_policy(policy: &ai::auth_policy::DispatchPolicy) -> bool {
    *policy == ai::auth_policy::DispatchPolicy::default()
}

fn digest(data: &Data) -> Result<String, String> {
    Ok(Record::new(data.child_id.clone(), 1, None, Event::StateRecorded {
        name: match (data.version, &data.role, &data.request.role) {
            (1,None,None)=>"ox.child_bootstrap.v1", _=>"ox.child_bootstrap.v2",
        }.into(), value: serde_json::to_value(data).map_err(|error| error.to_string())?,
    })?.digest)
}

fn auth_owner() -> Result<PathBuf, String> {
    ox_auth::auth_path().map_err(|error| error.to_string())
}

pub fn check_replay(parent: &Session, request_id: &str, request: &ChildInputRequest, child_id: Option<&str>) -> Result<(), String> {
    let mut rows = parent.entries().iter().filter(|entry| entry["type"] == "child_admission" && entry["request_id"] == request_id);
    let row = rows.next().ok_or("child admission binding missing")?;
    if rows.next().is_some() { return Err("duplicate child admission binding".into()); }
    let admitted: ChildInputRequest = serde_json::from_value(row["request"].clone()).map_err(|error| error.to_string())?;
    if admitted != *request { return Err("request ID conflicts with admitted child cwd/context".into()); }
    if let Some(child_id) = child_id {
        if row["child_id"] != child_id { return Err("child admission identity mismatch".into()); }
    }
    Ok(())
}

pub fn prepare_child(session: &Session, parent_cwd: &Path, request: ChildInputRequest, spec: &SpawnSpec,
    scope: &Scope, child_id: &str, parent_scope: &Scope, parent_generation: u64, excluded: &[String]) -> Result<PreparedChild, String> {
    prepare_with_role(session,parent_cwd,request,spec,scope,child_id,parent_scope,parent_generation,excluded,None,false)
}

pub(super) fn prepare_with_role(session: &Session, parent_cwd: &Path, request: ChildInputRequest, spec: &SpawnSpec,
    scope: &Scope, child_id: &str, parent_scope: &Scope, parent_generation: u64, excluded: &[String],
    role: Option<(crate::resources::roles::Settings,crate::resources::roles::AcceptedRole)>, preview:bool) -> Result<PreparedChild, String> {
    let auth_owner = auth_owner()?;
    let root = Root::admit(parent_cwd, request.cwd.as_deref())?;
    let inputs = ai::catalog::Inputs::capture(&root.path)?;
    let selection = if spec.model == "configured" { None } else { Some(spec.model.split_once('/').ok_or("model must be provider/model")?) };
    let client = ai::client::configured_for(Arc::new(inputs.clone()), selection)?;
    if spec.model != "configured" {
        let (provider, id) = spec.model.split_once('/').ok_or("model must be provider/model")?;
        if client.model().is_none_or(|model| model["provider"] != provider || model["id"] != id) {
            return Err("requested child model is not configured".into());
        }
    }
    let model = client.model().ok_or("child provider model unavailable")?;
    let (account_policy, auth_dispatch) = super::defaults::resolve_auth_policy(session, &json!({}))?;
    account_policy.validate_provider(model["provider"].as_str().ok_or("child model provider missing")?)?;
    child_compaction(&inputs.saved, &model)?;
    let provider = client.binding().ok_or("child provider binding unavailable")?;
    let mut limits = spec.limits.clone().ok_or("child limits missing")?;
    let levels = ai::thinking::levels(Some(&model));
    let effort = limits.reasoning_effort.clone().or_else(|| ["low", "off", "minimal"].into_iter()
        .find(|level| levels.iter().any(|available| available == level)).map(str::to_owned))
        .or_else(|| levels.first().map(|level| (*level).to_owned())).ok_or("no supported child reasoning level")?;
    ai::thinking::validate(Some(&model), &effort)?;
    limits.reasoning_effort = Some(effort);
    let files = crate::resources::load(&root.path, &inputs.resources)?;
    let paths = inputs.saved["skillPaths"].as_array().map(|values| values.iter().map(|value|
        value.as_str().map(str::to_owned).ok_or("saved skill path must be a string")).collect::<Result<Vec<_>, _>>()).transpose()?.unwrap_or_default();
    let mut system_prompt = crate::resources::system::compose_with_skill_paths(&root.path, &inputs.resources, &files, &paths)?;
    if let Some(instructions)=role.as_ref().and_then(|(settings,_)|settings.instructions.as_ref()) {
        system_prompt=Some(format!("{}\n\n{}",system_prompt.unwrap_or_default(),instructions));
    }
    let context = Snapshot::capture(session, request.context, excluded)?;
    let mut data = Data { version: if role.is_some(){2}else{1}, role:role.map(|(_,accepted)|accepted), child_id: child_id.into(), parent_id: session.header["id"].as_str().ok_or("missing parent identity")?.into(),
        parent_address: parent_scope.address.clone(), parent_attempt: parent_scope.attempt.clone(),
        parent_generation, request, root, scope: scope.clone(), limits, model, provider, auth_owner,
        account_policy, auth_dispatch, inputs, context, system_prompt };
    if data.role.is_some() {
        let effective=super::role_snapshot::effective_digest(&data)?;
        data.role.as_mut().expect("role present").effective_settings_digest=effective.clone();
        if preview {data.request.role.as_mut().ok_or("preview selection missing")?.expected_effective_settings_digest=effective;}
    }
    Ok(PreparedChild { digest: digest(&data)?, data })
}

impl PreparedChild {
    pub fn persist(&self, session: &mut Session) -> Result<(), String> {
        session.append("child_bootstrap", json!({"binding":self})).map_err(|error| error.to_string())?;
        Ok(())
    }

    pub fn load(session: &Session) -> Result<Self, String> {
        let value = &session.entries().iter().find(|entry| entry["type"] == "child_bootstrap").ok_or("child bootstrap missing")?["binding"];
        serde_json::from_value(value.clone()).map_err(|error| format!("invalid child bootstrap: {error}"))
    }

    pub fn effective_limits(&self, requested: &Limits) -> Limits {
        let mut limits = requested.clone();
        limits.tools = limits.tools.intersect(&self.data.limits.tools);
        limits.reasoning_effort = self.data.limits.reasoning_effort.clone();
        limits
    }
}

pub fn bootstrap_child(mut session: Session, limits: &Limits, scope: Scope, executor: Executor)
    -> Result<(AgentState, Box<dyn Client>), String> {
    let prepared = Arc::new(PreparedChild::load(&session)?);
    let limits = prepared.effective_limits(limits);
    let inputs = Arc::new(prepared.data.inputs.clone());
    let model = &prepared.data.model;
    let client = ai::client::configured_for(inputs.clone(), Some((model["provider"].as_str().ok_or("child model provider missing")?, model["id"].as_str().ok_or("child model ID missing")?)))?;
    let compaction_settings = child_compaction(&inputs.saved, model)?;
    let tool_policy = match std::env::var("OX_TOOL_POLICY") {
        Ok(policy) => serde_json::from_value(json!(policy)).map_err(|error| error.to_string())?,
        Err(std::env::VarError::NotPresent) => ToolPolicy::Inherit,
        Err(_) => return Err("OX_TOOL_POLICY must be UTF-8".into()),
    };
    session.append("model_change", json!({"provider":model["provider"],"modelId":model["id"]})).map_err(|error| error.to_string())?;
    session.append("thinking_level_change", json!({"thinkingLevel":limits.reasoning_effort})).map_err(|error| error.to_string())?;
    if let Some(role)=&prepared.data.role {
        session.append("role_applied",json!({"role":role,"attempt_id":scope.attempt,"accepted_limits":prepared.data.limits,"applied_limits":limits})).map_err(|e|e.to_string())?;
    }
    let mut state = AgentState::new(session);
    state.cwd = prepared.data.root.path.clone();
    state.tool_policy = tool_policy;
    state.child_limits = Some(limits.clone());
    state.saved_defaults = inputs.saved.clone();
    state.provider_model = Some(model.clone());
    state.compaction_settings = compaction_settings;
    state.child_inputs = Some(inputs);
    state.child_bootstrap = Some(prepared.clone());
    state.auth_policy = prepared.data.account_policy.clone();
    state.auth_dispatch = prepared.data.auth_dispatch;
    super::child_executor::configure(&mut state, scope, executor).map_err(|error| error.to_string())?;
    Ok((state, client))
}

fn child_compaction(saved: &Value, model: &Value) -> Result<crate::session::compaction::Settings, String> {
    let saved_enabled = saved.get("autoCompactionEnabled").map(|value|
        value.as_bool().ok_or("saved automatic policy must be boolean")).transpose()?;
    let settings = crate::session::compaction::settings::resolve(saved, Some(model),
        &crate::session::compaction::Settings { enabled: saved_enabled.unwrap_or(true),
            chosen: saved_enabled.is_some(), ..Default::default() })?;
    Ok(settings)
}

