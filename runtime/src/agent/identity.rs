use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::OnceLock};

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RuntimeIdentity {
    pub instance_id: String,
    pub pid: u32,
    pub started_at_ms: u64,
    pub executable: Option<PathBuf>,
    pub build: Value,
    pub protocol_version: u32,
    pub journal_schema: String,
}

pub fn runtime() -> &'static RuntimeIdentity {
    static IDENTITY: OnceLock<RuntimeIdentity> = OnceLock::new();
    IDENTITY.get_or_init(|| RuntimeIdentity {
        instance_id: uuid::Uuid::new_v4().to_string(),
        pid: std::process::id(),
        started_at_ms: chrono::Utc::now().timestamp_millis().max(0) as u64,
        executable: std::env::current_exe().ok(),
        protocol_version: ox_protocol::ui::UI_PROTOCOL,
        journal_schema: ox_protocol::canonical::journal::SCHEMA.into(),
        build: json!({
            "version": env!("OPENCLIS_CARD_VERSION"),
            "id": option_env!("OX_RUNTIME_BUILD_ID"),
            "sourceRevision": option_env!("OX_RUNTIME_BUILD_REVISION"),
            "sourceDirty": option_env!("OX_RUNTIME_BUILD_DIRTY").and_then(|value| value.parse::<bool>().ok()),
        }),
    })
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Observation {
    pub session_id: String,
    pub session_file: PathBuf,
    pub cwd: PathBuf,
    pub session_generation: u64,
    pub runtime_identity: RuntimeIdentity,
    pub lifecycle: Value,
}

impl Observation {
    pub fn new(session_id: String, session_file: PathBuf, cwd: PathBuf, generation: u64) -> Self {
        Self {
            session_id, session_file, cwd, session_generation: generation,
            runtime_identity: runtime().clone(),
            lifecycle: json!({"phase":"running","engineStopped":false,"socketRemoved":false,"processExited":null}),
        }
    }

    pub fn expected(&self) -> Expected {
        Expected {
            instance_id: self.runtime_identity.instance_id.clone(),
            session_id: self.session_id.clone(),
            session_generation: self.session_generation,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Expected {
    pub instance_id: String,
    pub session_id: String,
    pub session_generation: u64,
}

impl Expected {
    pub fn matches(&self, observation: &Observation) -> bool {
        self == &observation.expected()
    }
}
