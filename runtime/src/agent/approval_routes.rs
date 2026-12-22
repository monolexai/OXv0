use std::collections::BTreeMap;
use serde_json::{json,Value};
use crate::session::tree::Session;

pub struct Route {pub child:String,pub attempt:String,pub inner:String,pub sent:bool}
#[derive(Default)]
pub struct Routes {pub pending:BTreeMap<String,Route>,reverse:BTreeMap<(String,String,String),String>}
impl Routes {
    pub fn receive(&mut self,session:&mut Session,child:&str,attempt:&str,mut payload:Value)->Result<(),String>{
        let inner=payload["id"].as_str().ok_or("child approval ID missing")?.to_owned();
        let key=(child.into(),attempt.into(),inner.clone());
        if self.reverse.contains_key(&key){return Ok(());}
        let outer=uuid::Uuid::new_v4().to_string();
        let mut path=payload["approval_path"].as_array().cloned().unwrap_or_default();
        path.insert(0,json!(child));
        payload["id"]=json!(outer);payload["approval_path"]=json!(path);
        payload["child_id"]=json!(child);payload["child_attempt_id"]=json!(attempt);
        payload["forwarded_request_id"]=json!(inner);
        session.record_execution("execution_approval_requested",payload).map_err(|e|e.to_string())?;
        self.pending.insert(outer.clone(),Route{child:child.into(),attempt:attempt.into(),inner,sent:false});
        self.reverse.insert(key,outer);
        Ok(())
    }
    pub fn resolved(&mut self,session:&mut Session,child:&str,attempt:&str,payload:&Value)->Result<(),String>{
        let Some(inner)=payload["id"].as_str() else{return Err("child resolution ID missing".into());};
        let key=(child.into(),attempt.into(),inner.into());
        let Some(outer)=self.reverse.get(&key).cloned() else{return Ok(());};
        self.finish(session,&outer,payload["allowed"]==true,if payload["uncertain"]==true{"descendant resolution uncertain"}else{"child resolution"})
    }
    pub fn finish(&mut self,session:&mut Session,outer:&str,allowed:bool,reason:&str)->Result<(),String>{
        let Some(route)=self.pending.get(outer) else{return Ok(());};
        session.record_execution("execution_approval_resolved",json!({"schema":"ox.execution.v1","id":outer,"allowed":allowed,"uncertain":reason=="descendant resolution uncertain" || (route.sent && reason!="child resolution"),"reason":reason,"child_id":route.child,"child_attempt_id":route.attempt})).map_err(|e|e.to_string())?;
        let route=self.pending.remove(outer).expect("known route");
        self.reverse.remove(&(route.child,route.attempt,route.inner));
        Ok(())
    }
    pub fn close_child(&mut self,session:&mut Session,child:&str,attempt:&str)->Result<(),String>{
        let ids:Vec<_>=self.pending.iter().filter(|(_,r)|r.child==child && r.attempt==attempt).map(|(id,_)|id.clone()).collect();
        for id in ids{self.finish(session,&id,false,"child ended before approval completed")?;}
        Ok(())
    }
    pub fn visible(&self)->Value {
        json!(self.pending.iter().map(|(id,r)|json!({"id":id,"child_id":r.child,"attempt_id":r.attempt,"forwarded":r.sent})).collect::<Vec<_>>())
    }
}
