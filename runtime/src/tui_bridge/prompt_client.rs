use crate::Result;
use ox_protocol::prompt::{PromptAccessRequest,PromptOrigin,PromptReceipt,PromptStatus,PromptSubmission,SenderKind};
use tokio::io::{AsyncReadExt,AsyncWriteExt};
use tokio::net::UnixStream;
use std::{collections::BTreeMap,path::Path,time::Duration};

pub async fn run(args:Vec<String>)->Result<()> {
    let mut flags=BTreeMap::new();
    if args.len()%2!=0 {return Err("send requires flag/value pairs".into());}
    for pair in args.chunks_exact(2) {
        if !matches!(pair[0].as_str(),"--socket"|"--session"|"--sender-kind"|"--sender-id"|"--message-id"|"--text"|"--mode"|"--admission-id")
            || flags.insert(pair[0].as_str(),pair[1].as_str()).is_some() {return Err("invalid or duplicate send flag".into());}
    }
    let get=|key| flags.get(key).copied().ok_or_else(||format!("missing {key}"));
    let admission_id=flags.get("--admission-id").copied();
    if let Some(id)=admission_id { crate::agent::admission::validate_id(id)?; }
    let path=Path::new(get("--socket")?);
    if !path.is_absolute(){return Err("socket path must be absolute".into());}
    let kind=match get("--sender-kind")? {"human"=>SenderKind::Human,"agent"=>SenderKind::Agent,_=>return Err("invalid sender kind".into())};
    let prompt=PromptSubmission {origin:PromptOrigin {message_id:get("--message-id")?.into(),sender_id:get("--sender-id")?.into(),sender_kind:kind,session_id:get("--session")?.into()},text:get("--text")?.into()};
    use std::os::unix::fs::MetadataExt;
    let metadata=std::fs::symlink_metadata(path)?;
    if metadata.uid()!=unsafe{libc::geteuid()} {
        return Err("unsafe socket ownership/mode".into());
    }
    let mut stream=UnixStream::connect(path).await?;
    if stream.peer_cred()?.uid()!=metadata.uid(){return Err("socket peer identity mismatch".into());}
    let hello=tokio::time::timeout(Duration::from_secs(5),read(&mut stream)).await??;
    if hello["type"]!="hello" || hello["session"]["id"]!=prompt.origin.session_id {return Err("root session mismatch".into());}
    let mode=match flags.get("--mode").copied().unwrap_or("prompt") {
        "prompt"=>ox_protocol::prompt::PromptMode::Prompt,
        "steer"=>ox_protocol::prompt::PromptMode::Steer,
        _=>return Err("mode must be prompt or steer".into()),
    };
    let mut request=serde_json::to_value(PromptAccessRequest::SendPrompt{prompt:prompt.clone(),mode})?;
    if let Some(id)=admission_id { request["admissionId"]=serde_json::json!(id); }
    let mut bytes=serde_json::to_vec(&request)?;
    bytes.push(b'\n');
    let result=tokio::time::timeout(Duration::from_secs(35),async {
        stream.write_all(&bytes).await?;
        let mut value=read(&mut stream).await?;
        let admission=value.as_object_mut().and_then(|object|object.remove("admission"));
        let receipt:PromptReceipt=serde_json::from_value(value)?;
        if receipt.message_id!=prompt.origin.message_id || receipt.session_id!=prompt.origin.session_id {return Err("receipt identity mismatch".into());}
        if let Some(id)=admission_id {
            if matches!(receipt.status,PromptStatus::Accepted|PromptStatus::Queued)
                && admission.as_ref().is_none_or(|value|value["admissionId"]!=id || value["sessionId"]!=prompt.origin.session_id) {
                return Err("durable admission receipt identity missing or mismatched".into());
            }
        }
        Ok::<_,Box<dyn std::error::Error+Send+Sync>>((receipt,admission))
    }).await;
    let (receipt,admission)=match result {Ok(Ok(receipt))=>receipt,_=>(PromptReceipt::for_prompt(&prompt,PromptStatus::Unknown,Some("transport_unknown")),None)};
    let mut value=serde_json::to_value(&receipt)?;
    if let Some(admission)=admission { value["admission"]=admission; }
    if let Some(id)=admission_id {
        value["admissionId"]=serde_json::json!(id);
        if receipt.status==PromptStatus::Unknown {value["retryAdvice"]=serde_json::json!("query_same_admission_in_original_session");}
    }
    println!("{}",serde_json::to_string(&value)?);
    if !matches!(receipt.status,PromptStatus::Accepted|PromptStatus::Queued) {return Err("prompt not confirmed accepted; do not retry automatically".into());}
    Ok(())
}
async fn read(stream:&mut UnixStream)->Result<serde_json::Value> {
    let mut bytes=Vec::new();
    loop {
        let byte=stream.read_u8().await?;
        if byte==b'\n' {return Ok(serde_json::from_slice(&bytes)?);}
        bytes.push(byte);
    }
}
