use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Deserialize)]
struct Configuration { servers: Vec<ServerConfig> }

pub fn load(agent_directory: &Path) -> Result<Vec<ServerConfig>, String> {
    let bytes = match std::fs::read(agent_directory.join("language-servers.json")) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err("language-server configuration unavailable".into()),
    };
    let mut configuration: Configuration = serde_json::from_slice(&bytes).map_err(|_| "invalid language-server configuration")?;
    let mut ids = std::collections::BTreeSet::new();
    configuration.servers.retain(|server| server.validate().is_ok() && ids.insert(server.id.clone()));
    Ok(configuration.servers)
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ServerConfig {
    pub id: String,
    pub program: String,
    #[serde(default)]
    pub args: Vec<String>,
    pub language_id: String,
    pub extensions: Vec<String>,
    #[serde(default)]
    pub environment: BTreeMap<String, String>,
}

impl std::fmt::Debug for ServerConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("ServerConfig").field("id", &self.id).field("program", &self.program)
            .field("argument_count", &self.args.len()).field("language_id", &self.language_id)
            .field("extensions", &self.extensions).field("environment_names", &self.environment.keys().collect::<Vec<_>>()).finish()
    }
}

impl ServerConfig {
    pub fn validate(&self) -> Result<(), String> {
        if self.id.is_empty() || self.language_id.is_empty()
            || self.program.is_empty() || self.program.contains('\0')
            || self.args.iter().any(|arg| arg.contains('\0'))
            || self.environment.iter().any(|(key, value)| key.is_empty() || key.contains(['=', '\0']) || value.contains('\0')) {
            return Err("invalid language-server configuration".into());
        }
        Ok(())
    }
}

