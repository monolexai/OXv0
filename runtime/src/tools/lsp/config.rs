use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::Read;
use std::path::Path;

#[derive(Deserialize)]
struct Configuration { servers: Vec<ServerConfig> }

pub fn load(agent_directory: &Path) -> Result<Vec<ServerConfig>, String> {
    let file = match std::fs::File::open(agent_directory.join("language-servers.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(_) => return Err("language-server configuration unavailable".into()),
    };
    let mut bytes = Vec::new(); file.take(262_145).read_to_end(&mut bytes).map_err(|_| "language-server configuration read failed")?;
    if bytes.len() > 262_144 { return Err("language-server configuration exceeds 256 KiB".into()); }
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
        let name = |value: &str| !value.is_empty() && value.len() <= 64
            && value.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"_.-".contains(&byte));
        if !name(&self.id) || self.language_id.is_empty() || self.language_id.len() > 128
            || self.language_id.chars().any(char::is_control) || self.program.is_empty() || self.program.len() > 4096
            || self.program.chars().any(char::is_control)
            || self.args.iter().any(|arg| arg.len() > 8192 || arg.contains('\0'))
            || self.args.iter().map(String::len).sum::<usize>() > 64 * 1024
            || self.environment.iter().any(|(key, value)| !name(key)
                || key.contains('=') || value.len() > 8192 || value.contains('\0'))
            || self.environment.values().map(String::len).sum::<usize>() > 64 * 1024 {
            return Err("invalid or oversized language-server configuration".into());
        }
        Ok(())
    }
}

