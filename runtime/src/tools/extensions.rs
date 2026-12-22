use serde::Deserialize;
use serde_json::{json, Value};
use std::path::PathBuf;

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Tool {
    pub name: String,
    pub description: String,
    pub parameters: Value,
    pub executable: PathBuf,
    #[serde(default)]
    pub args: Vec<String>,
}

#[derive(Clone, Default)]
pub struct Snapshot {
    pub tools: Vec<Tool>,
    pub hooks: Vec<Tool>,
}

impl Snapshot {
    pub fn load() -> Self {
        Self { tools: load(), hooks: load_file("process-hooks.json") }
    }

    pub fn definitions(&self) -> Vec<Value> {
        self.tools.iter().map(|tool| json!({"type":"function","function":{
            "name":tool.name,"description":tool.description,"parameters":tool.parameters}})).collect()
    }
}

pub fn load() -> Vec<Tool> {
    load_file("process-tools.json")
}

fn report(line: String) {
    static REPORTED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
    let mut reported = REPORTED.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    if !reported.contains(&line) {
        eprintln!("{line}");
        reported.push(line);
    }
}

pub(crate) fn load_file(filename: &str) -> Vec<Tool> {
    let path = match std::env::current_dir().map_err(|e| e.to_string())
        .and_then(|cwd| crate::resources::Config::from_env(&cwd)) {
        Ok(config) => config.agent_dir.join(filename),
        Err(error) => { report(format!("{filename} not read: {error}")); return vec![]; }
    };
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return vec![],
        Err(error) => { report(format!("{} not read: {error}", path.display())); return vec![]; }
    };
    let entries: Vec<Value> = match serde_json::from_slice(&bytes) {
        Ok(entries) => entries,
        Err(error) => { report(format!("{} not used: {error}", path.display())); return vec![]; }
    };
    let mut tools: Vec<Tool> = entries.into_iter().filter_map(|entry| serde_json::from_value(entry).ok()).collect();
    let mut names = std::collections::HashSet::new();
    tools.retain(|tool| tool.name.starts_with("ext_") && tool.name.len() <= 64
        && tool.name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        && tool.executable.is_absolute() && tool.executable.is_file()
        && tool.parameters["type"] == "object" && !tool.description.trim().is_empty()
        && !tool.args.iter().any(|arg| arg.contains('\0'))
        && names.insert(tool.name.clone()));
    tools
}

pub fn definitions() -> Vec<Value> {
    load().into_iter().map(|tool| json!({"type":"function","function":{
        "name":tool.name,"description":tool.description,"parameters":tool.parameters}})).collect()
}

pub fn command(tool: &Tool, arguments: &Value) -> Result<String, String> {
    let arguments = serde_json::to_string(arguments).map_err(|e| e.to_string())?;
    if arguments.len() > 32768 { return Err("process tool arguments exceed 32 KiB".into()); }
    let executable = tool.executable.to_str().ok_or("process tool executable must be UTF-8")?;
    if executable.contains('\0') { return Err("invalid executable path".into()); }
    let quote = |value: &str| format!("'{}'", value.replace('\'', "'\\''"));
    let mut command = format!("exec {}", quote(executable));
    for argument in tool.args.iter().map(String::as_str).chain(std::iter::once(arguments.as_str())) {
        command.push(' ');
        command.push_str(&quote(argument));
    }
    Ok(command)
}

