use std::path::Path;
use tokio::process::Command;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy { Off, ReadOnly, WorkspaceWrite }

impl Policy {
    pub fn from_env() -> crate::Result<Self> {
        match std::env::var("OX_SANDBOX") {
            Err(std::env::VarError::NotPresent) => Ok(Self::Off),
            Ok(value) if value == "off" => Ok(Self::Off),
            Ok(value) if value == "read_only" => Ok(Self::ReadOnly),
            Ok(value) if value == "workspace_write" => Ok(Self::WorkspaceWrite),
            _ => Err("OX_SANDBOX must be off, read_only or workspace_write".into()),
        }
    }
    pub fn name(self) -> &'static str { match self { Self::Off=>"off", Self::ReadOnly=>"read_only", Self::WorkspaceWrite=>"workspace_write" } }
}

fn literal(path: &Path) -> crate::Result<String> {
    let path = path.to_str().ok_or("sandbox paths must be UTF-8")?;
    if path.chars().any(char::is_control) { return Err("sandbox path contains control characters".into()); }
    Ok(format!("\"{}\"", path.replace('\\', "\\\\").replace('"', "\\\"")))
}

pub fn command(program: &Path, cwd: &Path, policy: Policy) -> crate::Result<Command> {
    if policy == Policy::Off { return Ok(Command::new(program)); }
    if !cfg!(target_os="macos") { return Err("required OX sandbox backend is unavailable on this platform".into()); }
    let cwd = cwd.canonicalize()?;
    let program = program.canonicalize()?;
    let mut profile = include_str!("../../../vendor/codex/sandbox/seatbelt_base_policy.sbpl").to_string();
    profile.push_str(include_str!("../../../vendor/codex/sandbox/seatbelt_read_only_platform_defaults.sbpl"));
    profile.push_str(&format!("\n(allow file-read* (subpath {}))\n(allow file-read* file-map-executable (literal {}))\n", literal(&cwd)?, literal(&program)?));
    if policy == Policy::WorkspaceWrite { profile.push_str(&format!("(allow file-write* (subpath {}))\n", literal(&cwd)?)); }
    let mut protected = vec![cwd.join(".ox"), cwd.join(".git")];
    if let Some(home) = std::env::var_os("HOME") {
        let home=std::path::PathBuf::from(home);
        protected.extend([home.join(".ox"),home.join(".monolex/runtime/loop")]);
    }
    for key in ["OX_HOME","OX_AUTH_DIR"] { if let Some(path)=std::env::var_os(key) { protected.push(path.into()); } }
    for path in protected {
        let path=path.canonicalize().unwrap_or(path);
        profile.push_str(&format!("(deny file-read-data file-write* (subpath {}))\n",literal(&path)?));
    }
    let mut command=Command::new("/usr/bin/sandbox-exec");
    command.arg("-p").arg(profile).arg(program);
    command.env_clear().env("PATH","/usr/bin:/bin:/usr/sbin:/sbin").env("LANG","en_US.UTF-8");
    Ok(command)
}

