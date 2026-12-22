use super::{
    agent_config::Scope,
    child_bootstrap::{self, ChildInputRequest, Data, PreparedChild},
};
use crate::{
    resources::roles::{self, Catalog, Selection, Settings},
    session::tree::Session,
};
use ox_protocol::canonical::agents::{SpawnSpec, ToolPolicy};
use serde_json::json;
use std::{path::Path, sync::Arc};

pub fn effective_digest(data: &Data) -> Result<String, String> {
    roles::digest(
        "oxv0.role-effective.v1",
        &json!({"root":data.root,"model":data.model,"provider":data.provider,
        "limits":data.limits,"inputs":data.inputs,"system_prompt":data.system_prompt,
        "auth_owner":data.auth_owner,"account_policy":data.account_policy,"auth_dispatch":data.auth_dispatch}),
    )
}

pub fn catalog(cwd: &Path) -> Result<Catalog, String> {
    let (config, _) = crate::resources::Config::child_paths(cwd)?;
    Catalog::load(cwd, &config)
}

pub(super) fn prepare(
    session: &Session,
    cwd: &Path,
    mut request: ChildInputRequest,
    spec: &SpawnSpec,
    scope: &Scope,
    child_id: &str,
    parent_scope: &Scope,
    generation: u64,
    excluded: &[String],
    ceiling: &ToolPolicy,
    overrides: &Settings,
    preview_role: Option<&str>,
) -> Result<PreparedChild, String> {
    let root = child_bootstrap::Root::admit(cwd, request.cwd.as_deref())?;
    let inputs = crate::ai::catalog::Inputs::capture(&root.path)?;
    let (mut model, effort) = crate::session::view::configuration(session);
    if model.is_null() {
        model = crate::ai::client::configured_for(Arc::new(inputs.clone()), None)?
            .model()
            .ok_or("parent provider model unavailable")?;
    }
    let parent = Settings {
        model: Some(format!(
            "{}/{}",
            model["provider"]
                .as_str()
                .ok_or("parent provider missing")?,
            model["id"].as_str().ok_or("parent model missing")?
        )),
        reasoning_effort: Some(effort),
        tools: Some(ceiling.clone()),
        instructions: None,
    };
    let catalog = Catalog::load(&root.path, &inputs.resources)?;
    let id = preview_role
        .or_else(|| request.role.as_ref().map(|r| r.role_id.as_str()))
        .ok_or("role selection missing")?;
    let (settings, accepted) = catalog.resolve(id, &parent, overrides, ceiling)?;
    if preview_role.is_some() {
        request.role = Some(Selection {
            role_id: accepted.role_id.clone(),
            catalog_revision: accepted.catalog_revision.clone(),
            resolved_content_digest: accepted.resolved_content_digest.clone(),
            expected_effective_settings_digest: String::new(),
        });
    } else {
        let selection = request.role.as_ref().ok_or("role selection missing")?;
        if selection.catalog_revision != accepted.catalog_revision
            || selection.resolved_content_digest != accepted.resolved_content_digest
            || selection.expected_effective_settings_digest.is_empty()
        {
            return Err("role preview is stale; preview again".into());
        }
    }
    let mut effective = spec.clone();
    effective.model = settings.model.clone().ok_or("role model missing")?;
    let limits = effective.limits.as_mut().ok_or("role limits missing")?;
    limits.tools = settings.tools.clone().ok_or("role tools missing")?;
    limits.reasoning_effort = settings.reasoning_effort.clone();
    child_bootstrap::prepare_with_role(
        session,
        cwd,
        request,
        &effective,
        scope,
        child_id,
        parent_scope,
        generation,
        excluded,
        Some((settings, accepted)),
        preview_role.is_some(),
    )
}
