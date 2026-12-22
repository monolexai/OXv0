use serde::{Deserialize,Serialize};

#[derive(Clone,Copy,Debug,Default,Serialize,Deserialize,PartialEq,Eq)]
#[serde(rename_all="snake_case")]
pub enum Executor {
    #[default]
    Subprocess,
    InProcess,
}

#[derive(Clone,Debug,Serialize,Deserialize,PartialEq,Eq)]
#[serde(default)]
pub struct Config {
    pub executor:Executor,
    pub default_max_output_tokens:u32,
}
impl Default for Config {
    fn default()->Self {Self{executor:Executor::default(),default_max_output_tokens:2048}}
}
impl Config {
    pub fn load(settings:&serde_json::Value)->Result<Self,String>{
        let value=match std::env::var("OX_AGENT_CONFIG") {
            Ok(raw)=>serde_json::from_str(&raw).map_err(|e|format!("OX_AGENT_CONFIG: {e}"))?,
            Err(std::env::VarError::NotPresent)=>settings.get("agents").cloned().unwrap_or_else(||serde_json::json!({})),
            Err(_)=>return Err("OX_AGENT_CONFIG must be UTF-8".into()),
        };
        serde_json::from_value(value).map_err(|e|format!("agent config: {e}"))
    }
}

#[derive(Clone,Debug,Serialize,Deserialize)]
pub struct Scope {
    pub config:Config,
    pub root_session:String,
    #[serde(default)]
    pub address:String,
    #[serde(default)]
    pub attempt:String,
    pub depth:u32,
}
impl Default for Scope {
    fn default()->Self {Self::root(String::new(),Config::default())}
}
impl Scope {
    pub fn root(root_session:String,config:Config)->Self {Self{address:root_session.clone(),attempt:uuid::Uuid::new_v4().to_string(),root_session,config,depth:0}}
    pub fn child(&self,root_fallback:&str)->Self{
        Self{config:self.config.clone(),root_session:if self.root_session.is_empty(){root_fallback.into()}else{self.root_session.clone()},address:String::new(),attempt:String::new(),depth:self.depth+1}
    }
    pub fn from_child_env()->Result<Option<Self>,String>{
        let raw=match std::env::var("OX_AGENT_SCOPE") {
            Err(std::env::VarError::NotPresent)=>return Ok(None),
            Err(_)=>return Err("OX_AGENT_SCOPE must be UTF-8".into()),Ok(raw)=>raw,
        };
        let scope:Self=serde_json::from_str(&raw).map_err(|e|format!("agent scope: {e}"))?;
        Ok(Some(scope))
    }
}

