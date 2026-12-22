use ox_protocol::agent_address as address;
use serde::{Deserialize,Serialize};
use serde_json::{json,Value};
use std::collections::BTreeMap;

#[derive(Clone,Copy,Debug,Serialize,Deserialize,PartialEq,Eq)]
#[serde(rename_all="snake_case")]
pub enum Kind {Message,Report,AskParent,Escalate,DirectoryRequest,DirectoryResponse}

#[derive(Clone,Debug,Serialize,Deserialize,PartialEq,Eq)]
pub struct Envelope {
    pub id:String,
    pub source:String,
    pub source_attempt:String,
    pub target:String,
    pub target_attempt:Option<String>,
    pub kind:Kind,
    pub text:String,
    pub reply_to:Option<String>,
    pub hops:u32,
}
impl Envelope {
    pub fn validate(&self)->Result<(),String>{
        if self.id.is_empty()||!self.id.bytes().all(|b|b.is_ascii_alphanumeric()||b==b'-'||b==b'_') {return Err("graph message ID must be ASCII letters, digits, hyphens or underscores".into());}
        if !address::validate(&self.source)||!address::validate(&self.target)||!address::same_root(&self.source,&self.target){return Err("invalid or foreign graph address".into());}
        uuid::Uuid::parse_str(&self.source_attempt).map_err(|_|"invalid graph source attempt")?;
        if let Some(attempt)=&self.target_attempt {uuid::Uuid::parse_str(attempt).map_err(|_|"invalid graph target attempt")?;}
        Ok(())
    }
}

#[derive(Clone,Debug,Serialize,Deserialize)]
#[serde(tag="packet",rename_all="snake_case")]
pub enum Packet {
    Message{envelope:Envelope},
    Receipt{id:String,from:String,target:String,target_attempt:String,status:String,reason:Option<String>,hops:u32},
}
impl Packet {
    pub fn target(&self)->&str {match self{Self::Message{envelope}=>&envelope.target,Self::Receipt{target,..}=>target}}
    pub fn hop(&mut self){
        let hops=match self{Self::Message{envelope}=>&mut envelope.hops,Self::Receipt{hops,..}=>hops};
        *hops+=1;
    }
    pub fn receipt(envelope:&Envelope,status:&str,reason:Option<String>)->Self {
        Self::Receipt{id:envelope.id.clone(),from:envelope.target.clone(),target:envelope.source.clone(),target_attempt:envelope.source_attempt.clone(),status:status.into(),reason,hops:0}
    }
}

#[derive(Default)]
pub struct Mailbox {
    pub inbox:BTreeMap<String,Envelope>,
    pub received:BTreeMap<String,Envelope>,
    pub sent:BTreeMap<String,(Envelope,String,Option<String>)>,
}
impl Mailbox {
    pub fn view(&self)->Value {json!({"inbox":self.inbox.values().collect::<Vec<_>>(),"sent":self.sent.iter().map(|(id,(message,status,reason))|json!({"id":id,"target":message.target,"status":status,"reason":reason})).collect::<Vec<_>>()})}
    pub fn key(envelope:&Envelope)->String{format!("{}:{}:{}",envelope.source,envelope.source_attempt,envelope.id)}
}

