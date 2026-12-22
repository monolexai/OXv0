use super::state::AgentState;
use serde_json::{json,Value};
#[derive(Default)]
pub struct Budget {owner:Option<String>,pub limit:Option<(u64,bool)>,pub spent:u64,pub complete:bool}
pub fn parse(text:&str)->Option<(u64,bool)> {
    for token in text.split_whitespace() {
        let Some(value)=token.strip_prefix('+') else{continue;};
        let hard=value.ends_with('!');
        let value=value.strip_suffix('!').unwrap_or(value);
        let (number,multiplier)=match value.as_bytes().last().copied() {
            Some(b'k'|b'K')=>(&value[..value.len()-1],1000.0),
            Some(b'm'|b'M')=>(&value[..value.len()-1],1_000_000.0),
            _=>(value,1.0),
        };
        if number.is_empty()||number.bytes().any(|byte|!byte.is_ascii_digit()&&byte!=b'.'){continue;}
        let Some(total)=number.parse::<f64>().ok().map(|n|(n*multiplier).round())
            .filter(|n|n.is_finite()&&*n>=1.0&&*n<=1_000_000_000_000.0) else{continue;};
        return Some((total as u64,hard));
    }
    None
}
pub fn refresh(state:&mut AgentState) {
    let entries=state.session.active_entries();
    let Some(entry)=entries.iter().rev().find(|entry|entry["type"]=="message"&&entry["message"]["role"]=="user") else{return;};
    let id=entry["id"].as_str().map(str::to_owned);
    if state.turn_budget.owner==id{return;}
    let message=&entry["message"];
    let text=message["content"].as_str().map(str::to_owned).unwrap_or_else(||message["content"].as_array().into_iter().flatten()
        .filter_map(|block|block["text"].as_str()).collect::<Vec<_>>().join(" "));
    state.turn_budget=Budget{owner:id,limit:parse(&text),spent:0,complete:true};
}
pub fn charge(state:&mut AgentState,message:&Value) {
    if let Some(output)=message["usage"]["output"].as_u64(){state.turn_budget.spent=state.turn_budget.spent.saturating_add(output);}
    else {state.turn_budget.complete=false;}
}
pub fn refuse_spawn(state:&AgentState)->Result<(),String> {
    if let Some((total,true))=state.turn_budget.limit {
        if !state.turn_budget.complete || state.turn_budget.spent>=total {
            return Err(format!("agent spawn blocked: +Nk! turn output-token ceiling ({}/{total}; usage complete={}). Raise or drop +Nk! to continue.",
                state.turn_budget.spent,state.turn_budget.complete));
        }
    }
    Ok(())
}
impl Budget {
    pub fn value(&self)->Value {self.limit.map(|(total,hard)|json!({"total":total,"spent":self.spent,"hard":hard,
        "usageComplete":self.complete,"unit":"output_tokens"})).unwrap_or(Value::Null)}
}
