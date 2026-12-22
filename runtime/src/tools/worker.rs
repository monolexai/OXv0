use crate::Result;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::process::Stdio;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc,watch};
use ox_donor_stream_parser::{StreamTextChunk,StreamTextParser,Utf8StreamParser};
const CHECKPOINT_FRAME:usize=24*1024*1024;

pub(crate) fn checkpoint_exchange(frame:&Value)->Result<()> {
    use std::io::{BufRead,Read,Write};
    let result=(||->Result<()> {
        let bytes=serde_json::to_vec(frame)?;if bytes.len()>CHECKPOINT_FRAME{return Err("checkpoint frame exceeds bound".into());}
        let mut stdout=std::io::stdout().lock();stdout.write_all(&bytes)?;stdout.write_all(b"\n")?;stdout.flush()?;drop(stdout);
        let mut ack=String::new();std::io::stdin().lock().take(4097).read_line(&mut ack)?;
        if ack.len()>4096||!ack.ends_with('\n'){return Err("checkpoint acknowledgement missing or oversized".into());}
        let ack:Value=serde_json::from_str(&ack)?;
        if ack["ack"]!=frame["checkpoint"]{return Err("checkpoint owner refused acknowledgement".into());}Ok(())
    })();
    result.map_err(|e|Box::new(Uncertain(e.to_string())) as Box<dyn std::error::Error+Send+Sync>)
}

async fn checkpoint_frame(input:&mut (impl tokio::io::AsyncBufRead+Unpin))->Result<Value>{
    use tokio::io::AsyncBufReadExt;
    let mut bytes=Vec::new();
    loop {let available=input.fill_buf().await?;if available.is_empty(){return Err("native checkpoint stream ended before final frame".into());}
        let count=available.iter().position(|b|*b==b'\n').map(|n|n+1).unwrap_or(available.len());
        if bytes.len()+count>CHECKPOINT_FRAME{return Err("native checkpoint frame exceeds bound".into());}
        let ended=available[count-1]==b'\n';bytes.extend_from_slice(&available[..count]);input.consume(count);
        if ended{return serde_json::from_slice(&bytes).map_err(Into::into);}
    }
}

async fn checkpoint_exchange_owner(child:&mut super::process_group::ToolProcess,mut input:tokio::process::ChildStdin,
    stdout:tokio::process::ChildStdout,request:&[u8],owner:&mut crate::safety::checkpoint::OwnerCheckpoint)->Result<Value>{
    input.write_all(request).await?;input.write_all(b"\n").await?;input.flush().await?;
    let mut stdout=tokio::io::BufReader::new(stdout);
    loop {
        let frame=checkpoint_frame(&mut stdout).await?;
        if frame.get("checkpoint").is_some(){
            owner.handle(&frame)?;
            let mut ack=serde_json::to_vec(&json!({"ack":frame["checkpoint"],"ok":true}))?;ack.push(b'\n');input.write_all(&ack).await?;input.flush().await?;
        }else{
            if frame["uncertain"]==true||(!owner.finished()&&(owner.effect_possible()||frame.get("error").is_none())){return Err("native checkpoint outcome lacks confirmed completion".into());}
            input.shutdown().await?;drop(input);
            let status=child.wait().await?;if !status.success(){return Err(format!("native worker exited with {status}").into());}
            return Ok(frame);
        }
    }
}

#[derive(Debug)]
pub struct Uncertain(pub String);
impl std::fmt::Display for Uncertain {
    fn fmt(&self,f:&mut std::fmt::Formatter<'_>)->std::fmt::Result{write!(f,"Native tool outcome uncertain: {}. Inspect the affected files before retrying.",self.0)}
}
impl std::error::Error for Uncertain {}

async fn write_reply(bytes:&[u8])->Result<()> {
    let mut stdout=tokio::io::stdout();
    stdout.write_all(bytes).await?;
    stdout.flush().await?;
    Ok(())
}

fn acknowledge(result:Result<Value>,mutating:bool)->Result<Value>{
    let value=result.map_err(|error|if mutating {Box::new(Uncertain(error.to_string())) as Box<dyn std::error::Error+Send+Sync>}else{error})?;
    if value.get("error").is_none() && !value["text"].is_string(){
        if mutating{return Err(Box::new(Uncertain("worker reply has no output".into())));}
        return Err("worker reply has no output".into());
    }
    Ok(value)
}

struct ProtocolText;
impl StreamTextParser for ProtocolText {
    type Extracted=();
    fn push_str(&mut self,text:&str)->StreamTextChunk<()> {StreamTextChunk{visible_text:text.into(),extracted:Vec::new()}}
    fn finish(&mut self)->StreamTextChunk<()> {StreamTextChunk::default()}
}

async fn read_reply(mut input:impl tokio::io::AsyncRead+Unpin)->Result<String>{
    let mut decoder=Utf8StreamParser::new(ProtocolText);
    let mut text=String::new();let mut bytes=0usize;let mut buffer=[0u8;4096];
    loop {
        let count=input.read(&mut buffer).await?;
        if count==0 {break;}
        bytes+=count;
        if bytes>8*1024*1024 {return Err("native tool output exceeds 8 MiB".into());}
        text.push_str(&decoder.push_bytes(&buffer[..count])?.visible_text);
    }
    text.push_str(&decoder.finish()?.visible_text);
    Ok(text)
}

async fn exchange(
    child:&mut super::process_group::ToolProcess,
    mut input:tokio::process::ChildStdin,
    stdout:tokio::process::ChildStdout,
    request:&[u8],
)->Result<Value> {
    input.write_all(request).await?; input.shutdown().await?; drop(input);
    let text=read_reply(stdout).await?;
    let status=child.wait().await?;
    if !status.success(){return Err(format!("sandboxed native tool exited with {status}").into());}
    serde_json::from_str::<Value>(&text).map_err(Into::into)
}

pub async fn serve() -> Result<()> {
    use std::io::{BufRead,Read};
    let mut input=Vec::new();
    std::io::stdin().lock().take(1024*1024+1).read_until(b'\n',&mut input)?;
    if input.len()>1024*1024 {return Err("tool-worker request exceeds 1 MiB".into());}
    let request:Value=serde_json::from_slice(&input)?;
    let name=request["name"].as_str().ok_or("missing native tool name")?;
    let cwd=std::env::current_dir()?;
    let (_,cancel)=watch::channel(false);
    let arguments=&request["arguments"];
    let checkpoint=request["checkpoint_owner"]==true;
    if name=="read" {
        if let Some(image)=super::image::read(arguments,&cwd,&cancel)? {
            let reply=serde_json::to_vec(&json!({"text":"Read image","details":null,"images":[image]}))?;
            if reply.len()>8*1024*1024 {return Err("worker image output exceeds 8 MiB".into());}
            write_reply(&reply).await?;
            return Ok(());
        }
    }
    let value=crate::safety::checkpoint::with_remote(checkpoint,||match name {
        "read"|"write"|"edit"=>super::files::execute(name,arguments,&cwd,&cancel),
        "ls"=>super::ls::execute(arguments,&cwd,&cancel),
        "find"=>super::find::execute(arguments,&cwd,&cancel),
        "grep"=>super::grep::execute(arguments,&cwd,&cancel),
        _=>return Err("tool-worker accepts only native file tools".into()),
    });
    let reply=match value {Ok((text,details))=>json!({"text":text,"details":details}),Err(error)=>json!({"error":error.to_string(),"uncertain":error.downcast_ref::<Uncertain>().is_some()})};
    let mut bytes=serde_json::to_vec(&reply)?;
    if bytes.len()>2*1024*1024 {return Err("tool-worker result exceeds 2 MiB".into());}
    if checkpoint{bytes.push(b'\n');}write_reply(&bytes).await?;
    Ok(())
}

pub async fn execute(name:String, mut arguments:Value, cwd:PathBuf, output:mpsc::Sender<Vec<u8>>, mut cancel:watch::Receiver<bool>) -> Result<super::executor::Output> {
    let mutating=matches!(name.as_str(),"write"|"edit");
    let policy=super::sandbox::Policy::from_env()?;
    require_mutation_policy(&name,policy)?;
    let mut checkpoint=if mutating&&arguments.get("_ox_checkpoint").is_some(){Some(crate::safety::checkpoint::OwnerCheckpoint::new(&cwd,&arguments)?)}else{None};
    if let Some(args)=arguments.as_object_mut(){args.remove("_ox_checkpoint");}
    let request=serde_json::to_vec(&json!({"name":name,"arguments":arguments,"checkpoint_owner":checkpoint.is_some()}))?;
    if request.len()>1024*1024 {return Err("native tool request exceeds 1 MiB".into());}
    let mut command=super::sandbox::command(&std::env::current_exe()?,&cwd,policy)?;
    command.arg("tool-worker").current_dir(cwd).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null());
    let mut child=super::process_group::ToolProcess::spawn(&mut command)?;
    let input=child.take_stdin().ok_or("missing worker input")?;
    let stdout=child.take_stdout().ok_or("missing worker output")?;
    let result:Result<Value>=tokio::select! {
        biased;
        _=async {if !*cancel.borrow(){let _=cancel.changed().await;}}=>Err("native tool cancelled".into()),
        _=tokio::time::sleep(std::time::Duration::from_secs(120))=>Err("native tool timed out".into()),
        result=async {match checkpoint.as_mut(){Some(owner)=>checkpoint_exchange_owner(&mut child,input,stdout,&request,owner).await,
            None=>exchange(&mut child,input,stdout,&request).await}}=>result,
    };
    let result=match result {
        Err(error)=>{
            let termination=child.terminate().await;
            let message=format!("{error}; {termination}");
            if termination.custody_uncertain {return Err(Box::new(Uncertain(message)));}
            Err(message.into())
        }
        result=>result,
    };
    let result=acknowledge(result,mutating)?;
    if let Some(error)=result["error"].as_str(){return Err(error.to_string().into());}
    output.send(result["text"].as_str().ok_or("missing tool output")?.as_bytes().to_vec()).await.map_err(|_|"tool output closed")?;
    Ok(super::executor::Output{exit_code:Some(0),cancelled:false,timed_out:false,details:result["details"].clone(),images:result["images"].as_array().cloned().unwrap_or_default()})
}

fn require_mutation_policy(name:&str,policy:super::sandbox::Policy)->Result<()> {
    if policy==super::sandbox::Policy::ReadOnly&&matches!(name,"write"|"edit") {
        return Err("native file mutation denied by read_only sandbox".into());
    }
    Ok(())
}

