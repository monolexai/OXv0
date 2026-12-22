use super::{state::AgentState,types::{EngineCommand,EngineEvent}};
use serde_json::{json,Value};
use tokio::sync::mpsc;

pub fn available(state:&AgentState)->Result<(),String> {
    available_for(state.provider_model.as_ref())
}

pub(super) fn available_for(model:Option<&Value>)->Result<(),String> {
    use ox_status::service::CredentialSource;
    if !matches!(ox_status::native::credential_status().source,CredentialSource::Stored|CredentialSource::Environment) {
        return Err("Auto thinking asks a small model how hard each request is; sign in to TypeSafe (Jev), or pick another model as judgeModel in settings.json".into());
    }
    if !crate::ai::thinking::levels(model).iter().any(|v|matches!(*v,"low"|"medium"|"high"|"xhigh"|"max"|"ultra")) {
        return Err("This model has no supported automatic reasoning level".into());
    }
    Ok(())
}

pub fn configured(state:&AgentState)->bool {
    state.session.active_entries().iter().rev().find(|entry|crate::session::view::thinking_choice(entry))
        .map(|entry|entry["configured"]=="auto")
        .unwrap_or_else(||state.saved_defaults["defaultThinkingLevel"]=="auto")
}

pub fn fallback(state:&AgentState)->String {
    fallback_for(state,state.provider_model.as_ref())
}

pub(super) fn fallback_for(state:&AgentState,model:Option<&Value>)->String {
    let previous=state.thinking();
    let levels=crate::ai::thinking::levels(model);
    if levels.contains(&previous.as_str()) && previous!="off" {previous}
    else {levels.iter().find(|level|matches!(**level,"low"|"medium"|"high"|"xhigh"|"max"|"ultra")).copied().unwrap_or("off").into()}
}

fn maximum(levels:&[&str])->&'static str {
    ["ultra","max","xhigh","high","medium","low","minimal","off"]
        .into_iter().find(|level|levels.contains(level)).unwrap_or("off")
}

pub async fn resolve(state:&mut AgentState,commands:&mut mpsc::Receiver<EngineCommand>,
    output:&mpsc::Sender<EngineEvent>)->Result<(),String> {
    if !configured(state){return Ok(());}
    let messages=state.session.active_messages();
    let prompt=messages.iter().rev().find(|message|message["role"]=="user").map(|message|{
        message["content"].as_str().map(str::to_owned).unwrap_or_else(||message["content"].as_array().into_iter().flatten()
            .filter_map(|block|block["text"].as_str()).collect::<Vec<_>>().join("\n"))
    }).unwrap_or_default();
    let levels=crate::ai::thinking::levels(state.provider_model.as_ref());
    let mut level=fallback(state);
    let mut reason="fallback";
    let mut input_tokens=None;
    let mut judged_by=None;
    if prompt.split(|c:char|!c.is_alphanumeric()).any(|word|word.eq_ignore_ascii_case("ultrathink")) {
        level=maximum(&levels).into();
        reason="ultrathink";
    } else if available(state).is_ok() {
        let prompt=ox_status::bounded_text(&prompt);
        let mut task=tokio::task::spawn_blocking(move||ox_status::native::difficulty_owned(&prompt));
        let deadline=tokio::time::sleep(std::time::Duration::from_secs(4));
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                result=&mut task=>{
                    if let Ok(Ok(decision))=result {
                        if levels.contains(&decision.level.as_str()) {level=decision.level;reason="judged";}
                        input_tokens=Some(decision.input_tokens);judged_by=Some(decision.model);
                    }
                    break;
                },
                _=&mut deadline=>break,
                command=commands.recv()=>{
                    super::r#loop::control(state,command);
                    if state.abort||state.shutdown{return Err("automatic thinking cancelled".into());}
                }
            }
        }
    }
    state.session.append("thinking_level_change",json!({"thinkingLevel":level,"configured":"auto","reason":reason}))
        .map_err(|e|e.to_string())?;
    if let Some(tokens)=input_tokens {
        state.session.append("usage",json!({"purpose":"auto_thinking","model":judged_by,
            "usage":{"input":tokens,"cost":null,"costAvailable":false}})).map_err(|e|e.to_string())?;
    }
    super::r#loop::emit(state,commands,output,EngineEvent::ThinkingResolved{configured:"auto".into(),level}).await
        .then_some(()).ok_or_else(||"thinking notification owner closed".into())
}

