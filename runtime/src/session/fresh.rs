use crate::{control::{storage, client}, agent::{identity, state::AgentState}, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::{Path, PathBuf}, sync::OnceLock};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all="camelCase")]
pub struct Settings {pub provider:String,pub model:String,pub thinking:Option<String>,pub agent_dir:PathBuf,pub auth_dir:PathBuf,pub session_dir:PathBuf}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all="camelCase")]
pub struct Descriptor {pub schema:String,pub operation_id:String,pub request_digest:String,pub flavor:String,pub expected_cwd:PathBuf,pub settings:Settings,pub publication_path:PathBuf}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pty {pub session_id:String,pub daemon_boot_id:String,pub session_generation:u64}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all="camelCase")]
struct Reservation {schema:String,descriptor:Descriptor,pty:Pty,session_id:String,session_file:PathBuf}
static DESCRIPTOR:OnceLock<(Descriptor,Pty)>=OnceLock::new();

fn bounded(value:&str)->bool {!value.is_empty()&&value.len()<=256}
fn private_directory(path:&Path)->Result<()> {
    storage::directory(path)?;
    for directory in path.ancestors(){storage::sync_directory(directory)?;}
    Ok(())
}
impl Descriptor {
    fn validate(&self)->Result<()> {
        if self.flavor!="ox-v0"||!bounded(&self.operation_id) {
            return Err("invalid native fresh descriptor".into());
        }
        Ok(())
    }
}

pub fn prepare_process()->Result<()> {
    let args:Vec<_>=std::env::args().collect();
    if !args.iter().any(|arg|arg=="--fresh-root-descriptor"){return Ok(());}
    if args.len()!=4||args[1]!="rpc"||args[2]!="--fresh-root-descriptor"{return Err("fresh root descriptor requires root rpc and no other session arguments".into());}
    let path=Path::new(&args[3]);
    let descriptor:Descriptor=storage::read_json(path)?;descriptor.validate()?;
    if std::env::vars_os().any(|(key,_)|{
        let key=key.to_string_lossy();key.starts_with("OXV0_")||key.ends_with("_API_KEY")||key.ends_with("_AUTH_TOKEN")||key.ends_with("_ACCESS_TOKEN")||key.ends_with("_OAUTH_TOKEN")
    }) {return Err("fresh launch refuses ambient provider configuration or credentials; use explicit scope storage".into());}
    let read=|key:&str|->Result<String>{let value=std::env::var(key)?;if !bounded(&value){return Err("invalid fresh PTY identity".into());}Ok(value)};
    let pty=Pty {session_id:read("MONOLEX_PTY_SESSION")?,daemon_boot_id:read("MONOLEX_PTY_DAEMON_BOOT_ID")?,session_generation:read("MONOLEX_PTY_SESSION_GENERATION")?.parse()?};
    for path in [&descriptor.settings.agent_dir,&descriptor.settings.auth_dir,&descriptor.settings.session_dir] {private_directory(path)?;}
    private_directory(descriptor.publication_path.parent().ok_or("publication parent missing")?)?;
    std::env::set_var("OX_CODING_AGENT_DIR",&descriptor.settings.agent_dir);
    std::env::set_var("OX_HOME",&descriptor.settings.agent_dir);
    std::env::set_var("OX_AUTH_DIR",&descriptor.settings.auth_dir);
    std::env::set_var("OX_CODING_AGENT_SESSION_DIR",&descriptor.settings.session_dir);
    std::env::set_var("OX_ROOT_DETACH","1");
    let _=DESCRIPTOR.set((descriptor,pty));Ok(())
}
pub fn descriptor()->Option<&'static Descriptor>{DESCRIPTOR.get().map(|v|&v.0)}
pub fn configured_client()->Result<Box<dyn crate::ai::client::Client>>{
    let d=descriptor().ok_or("fresh descriptor unavailable")?;
    let inputs=std::sync::Arc::new(crate::ai::catalog::Inputs::capture(&d.expected_cwd)?);
    let client=crate::ai::catalog::prepare_selection_in(inputs,&d.settings.provider,&d.settings.model)?;
    Ok(client)
}
fn reservation_path(root:&Path,descriptor:&Descriptor)->PathBuf {root.join(format!("{:x}.json",Sha256::digest(descriptor.operation_id.as_bytes())))}

fn reserve(descriptor:&Descriptor,pty:&Pty)->Result<(Reservation,bool)> {
    reserve_at(&storage::root()?.join("fresh-roots"),descriptor,pty)
}
fn reserve_at(root:&Path,descriptor:&Descriptor,pty:&Pty)->Result<(Reservation,bool)> {
    let path=reservation_path(root,descriptor);private_directory(path.parent().ok_or("reservation parent missing")?)?;
    let _lock=storage::lock(&path.with_extension("lock"))?;
    if path.try_exists()? {
        let row:Reservation=storage::read_json(&path)?;
        if row.descriptor!=*descriptor||row.pty!=*pty{return Err("fresh operation key conflicts with retained descriptor or PTY".into());}
        return Ok((row,false));
    }
    let session_id=uuid::Uuid::new_v4().to_string();
    let row=Reservation{schema:"ox.native-reservation.v1".into(),descriptor:descriptor.clone(),pty:pty.clone(),session_file:descriptor.settings.session_dir.join(format!("fresh_{session_id}.jsonl")),session_id};
    publish_exclusive(&path,&row)?;Ok((row,true))
}

fn publish_exclusive(path:&Path,value:&impl Serialize)->Result<()> {
    let parent=path.parent().ok_or("publication parent missing")?;
    let temporary=parent.join(format!(".pending-{}",uuid::Uuid::new_v4()));
    storage::create_json(&temporary,value)?;
    std::fs::hard_link(&temporary,path)?;
    storage::sync_directory(parent)?;
    std::fs::remove_file(&temporary)?;Ok(())
}

pub async fn open()->Result<Option<super::tree::Session>> {
    let (descriptor,pty)=DESCRIPTOR.get().ok_or("fresh process was not prepared")?;
    let (row,new)=reserve(descriptor,pty)?;
    if new {return Ok(Some(super::tree::Session::create(&row.session_file,&descriptor.expected_cwd)?));}
    validate_journal(&row)?;
    let publication:Value=storage::read_json(&descriptor.publication_path)?;
    let owner=&publication["nativeOwner"];
    if publication["operationId"]!=descriptor.operation_id
        ||!serde_json::from_value::<Pty>(publication["pty"].clone()).is_ok_and(|value|value==*pty)||publication["sessionFile"]!=json!(row.session_file)
        ||owner["sessionId"]!=row.session_id{return Err("fresh publication conflicts with reservation".into());}
    let socket=Path::new(owner["socket"].as_str().ok_or("publication socket missing")?);
    let root=client::probe(socket).await?;
    let expected=identity::Expected{instance_id:owner["instanceId"].as_str().ok_or("publication instance missing")?.into(),session_id:row.session_id,session_generation:owner["sessionGeneration"].as_u64().ok_or("publication generation missing")?};
    if root.target!=expected||root.session_file!=row.session_file{return Err("fresh owner process or generation changed".into());}
    let snapshot=client::snapshot(socket,&expected).await?;
    println!("{}",json!({"type":"listening","socket":socket,"sessionId":expected.session_id,"sessionFile":root.session_file,"cwd":root.cwd,"runtimeIdentity":snapshot["runtimeIdentity"]}));
    Ok(None)
}

fn validate_journal(row:&Reservation)->Result<()> {
    let snapshot=super::tree::Session::read_snapshot(&row.session_file)?;
    if snapshot.header["id"]!=row.session_id{return Err("reserved native journal is foreign".into());}
    Ok(())
}

pub fn bind_state(state:&mut AgentState)->Result<()> {
    if let Some(descriptor)=descriptor(){
        crate::agent::settings::apply(state,crate::agent::settings::Change::Thinking(descriptor.settings.thinking.clone().unwrap_or("off".into())),false)?;
        state.native_launch=Some(serde_json::to_value(descriptor)?);
    }
    Ok(())
}
fn start_identity(pid:u32)->Result<String>{
    let process=crate::control::process::sample(pid)?.filter(|p|p.running).ok_or("native publisher not live")?;
    #[cfg(target_os="macos")] let prefix="macos-proc-start:v1:";
    #[cfg(target_os="linux")] let prefix="linux-starttime:";
    #[cfg(not(any(target_os="macos",target_os="linux")))] let prefix="unsupported:";
    Ok(format!("{prefix}{}",process.start_id))
}
pub async fn publish(socket:&Path,commands:&tokio::sync::mpsc::Sender<crate::agent::types::EngineCommand>)->Result<()> {
    let Some((descriptor,pty))=DESCRIPTOR.get() else{return Ok(());};
    let (reply,received)=tokio::sync::oneshot::channel();commands.send(crate::agent::types::EngineCommand::GetState{reply}).await?;
    let state=received.await?;
    let identity=identity::runtime();let start=start_identity(identity.pid)?;
    let value=json!({"schema":"monolex.ox-worktree-publication.v1","operationId":descriptor.operation_id,"requestDigest":descriptor.request_digest,"flavor":descriptor.flavor,
        "pty":pty,"publisherProcess":{"pid":identity.pid,"startIdentity":start},
        "nativeOwner":{"pid":identity.pid,"startIdentity":start,"instanceId":identity.instance_id,"sessionId":state["sessionId"],"sessionGeneration":state["sessionGeneration"],"socket":socket},
        "createdOwnerId":identity.instance_id,"sessionFile":state["sessionFile"],"cwd":state["cwd"],"settings":descriptor.settings});
    publish_exclusive(&descriptor.publication_path,&value)
}

