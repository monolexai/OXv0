use super::{state::AgentState,types::{EngineCommand,EngineEvent}};
use serde::{Serialize,Deserialize};
use serde_json::{json,Value};
use tokio::sync::mpsc;
use std::io::Write;

#[derive(Clone,Serialize,Deserialize)]
pub struct Document {pub id:String,pub path:String,pub content:String}

pub fn restore(session:&crate::session::tree::Session)->(bool,Option<Document>) {
    let mut mode=false;let mut document=None;
    for entry in session.active_entries() {
        match entry["type"].as_str() {
            Some("plan_mode")=>{mode=entry["enabled"]==true;if mode {document=None;}},
            Some("plan_document")=>document=serde_json::from_value(entry["document"].clone()).ok(),
            Some("admission_recorded") if entry["schema"]=="ox.admission.v1"=>{
                if entry["planReview"]["action"]=="approve" {mode=false;}
                if matches!(entry["planReview"]["action"].as_str(),Some("approve"|"refine")) {document=None;}
            },
            _=>{},
        }
    }
    (mode,document)
}

pub fn command(state:&mut AgentState,operation:&str,notes:Option<String>)->Result<Value,String> {
    command_for(state,operation,notes,None)
}

pub fn command_for(state:&mut AgentState,operation:&str,notes:Option<String>,document_id:Option<&str>)->Result<Value,String> {
    if operation=="status"{return Ok(json!({"enabled":state.plan_mode,"document":state.plan_document,"expected":state.observation.borrow().expected()}));}
    if state.shutdown {return Err("plan review requires an idle session".into());}
    if matches!(operation,"refine"|"approve"|"cancel") && document_id.is_some_and(|id|
        state.plan_document.as_ref().is_none_or(|document|document.id!=id)) {
        return Err("the reviewed plan changed; refresh it before acting".into());
    }
    let mut admission=None;
    match operation {
        "enter"=>{
            if !state.plan_mode {
                state.session.append("plan_mode",json!({"enabled":true})).map_err(|e|e.to_string())?;
                state.plan_mode=true;state.plan_document=None;
            }
        }
        "cancel"=>{
            state.session.append("plan_mode",json!({"enabled":false,"cancelled":true})).map_err(|e|e.to_string())?;
            state.plan_mode=false;
        }
        "refine"|"approve" if !state.plan_mode=>{}
        "refine"|"approve"=>{
            let document=state.plan_document.as_ref().ok_or("no proposed plan to review")?;
            let text=if operation=="refine" {
                let notes=notes.filter(|notes|!notes.trim().is_empty()).ok_or("refine needs nonempty review notes")?;
                if notes.len()>64*1024 {return Err("review notes exceed 64 KiB".into());}
                notes
            } else {format!("Execute the approved plan:\n\n{}",document.content)};
            let id=document.id.clone();
            admission=Some(super::admission::admit_plan_review(state,text,&id,operation=="approve")?);
            if operation=="approve" {state.plan_mode=false;}
            state.plan_document=None;
        }
        _=>return Err("plan action must be enter, status, refine, approve or cancel".into()),
    }
    Ok(json!({"enabled":state.plan_mode,"document":state.plan_document,"action":operation,"admission":admission,"expected":state.observation.borrow().expected()}))
}

pub fn definitions(planning:bool)->Vec<Value> {
    let mut definitions=vec![json!({"type":"function","function":{"name":"todo",
        "description":"Record the current plan as bounded items with pending, in_progress or completed status.",
        "parameters":{"type":"object","properties":{"items":{"type":"array","maxItems":64,
            "items":{"type":"object","properties":{"id":{"type":"string"},"text":{"type":"string"},"status":{"type":"string","enum":["pending","in_progress","completed"]}},
                "required":["text","status"],"additionalProperties":false}}},"required":["items"],"additionalProperties":false}}})];
    if planning {definitions.push(json!({"type":"function","function":{"name":"propose_plan",
        "description":"Save a plan document for the user's Refine or Approve decision. This does not approve or execute it.",
        "parameters":{"type":"object","properties":{"content":{"type":"string","maxLength":65536}},"required":["content"],"additionalProperties":false}}}));}
    definitions
}

pub async fn tool(state:&mut AgentState,commands:&mut mpsc::Receiver<EngineCommand>,
    output:&mpsc::Sender<EngineEvent>,name:&str,args:&Value)->Result<Value,String> {
    let (result,event)=if name=="todo" {
        let items=args["items"].as_array().filter(|items|items.len()<=64).ok_or("todo requires at most 64 items")?;
        let mut plan=vec![];let mut ids=std::collections::BTreeSet::new();
        for (index,item) in items.iter().enumerate() {
            let text=item["text"].as_str().filter(|text|!text.trim().is_empty()&&text.len()<=16*1024).ok_or("invalid todo text")?;
            let status=item["status"].as_str().filter(|status|matches!(*status,"pending"|"in_progress"|"completed")).ok_or("invalid todo status")?;
            let id=item["id"].as_str().map(str::to_owned).unwrap_or_else(||index.to_string());
            if id.is_empty()||id.len()>128||!ids.insert(id.clone()){return Err("invalid or duplicate todo id".into());}
            plan.push(json!({"id":id,"step":text,"status":status}));
        }
        let value=json!({"plan":plan});
        state.session.append("todo",value.clone()).map_err(|e|e.to_string())?;
        (value.clone(),EngineEvent::PlanUpdate(value))
    } else {
        if !state.plan_mode {return Err("propose_plan requires plan mode".into());}
        let content=args["content"].as_str().filter(|text|!text.trim().is_empty()&&text.len()<=256*1024).ok_or("plan must contain 1..256 KiB")?;
        let directory=state.session.path.with_extension("plans");
        std::fs::create_dir_all(&directory).map_err(|e|e.to_string())?;
        let id=uuid::Uuid::new_v4().to_string();
        let path=directory.join(format!("{id}.md"));
        let mut options=std::fs::OpenOptions::new();options.create_new(true).write(true);
        #[cfg(unix)] {use std::os::unix::fs::OpenOptionsExt;options.mode(0o600);}
        let mut file=options.open(&path).map_err(|e|e.to_string())?;
        file.write_all(content.as_bytes()).and_then(|_|file.sync_all()).map_err(|e|e.to_string())?;
        let document=Document{id,path:path.to_string_lossy().into_owned(),content:content.into()};
        state.session.append("plan_document",json!({"document":document})).map_err(|e|e.to_string())?;
        state.plan_document=Some(document.clone());
        (json!({"saved":document.path}),EngineEvent::PlanProposed(json!(document)))
    };
    if !super::r#loop::emit(state,commands,output,event).await{return Err("plan output closed".into());}
    Ok(result)
}
