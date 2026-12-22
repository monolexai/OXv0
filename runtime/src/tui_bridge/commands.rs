use crate::agent::types::{EngineCommand, Query, StreamingBehavior};
use crate::Result;
use serde_json::{json, Value};
use tokio::sync::{mpsc, oneshot};

pub async fn dispatch(
    value: Value,
    sender: mpsc::Sender<EngineCommand>,
    admitted: oneshot::Sender<()>,
) -> Value {
    dispatch_inner(value, sender, admitted, None).await
}

pub(crate) async fn dispatch_controlled(
    value: Value,
    sender: mpsc::Sender<EngineCommand>,
    admitted: oneshot::Sender<()>,
    lease: super::control::Lease,
) -> Value {
    dispatch_inner(value, sender, admitted, Some(lease)).await
}

async fn dispatch_inner(
    value: Value,
    sender: mpsc::Sender<EngineCommand>,
    admitted: oneshot::Sender<()>,
    lease: Option<super::control::Lease>,
) -> Value {
    let mut commands = OrderedSender {
        sender,
        admitted: Some(admitted),
        lease,
    };
    let kind = value["type"].as_str().unwrap_or("");
    let result = request(kind, &value, &mut commands).await;
    commands.admit();
    match result {
        Ok(data) => {
            json!({"type":"response","id":value["id"],"command":kind,"success":true,"data":data})
        }
        Err(error) => {
            let data = error.downcast_ref::<crate::session::selection::MissingCwd>()
                .map(|issue| json!({"code":"missing_session_cwd","sessionCwd":issue.stored,"fallbackCwd":issue.fallback}));
            json!({"type":"response","id":value["id"],"command":kind,"success":false,"error":error.to_string(),"data":data})
        }
    }
}

struct OrderedSender {
    sender: mpsc::Sender<EngineCommand>,
    admitted: Option<oneshot::Sender<()>>,
    lease: Option<super::control::Lease>,
}
impl OrderedSender {
    fn admit(&mut self) {
        if let Some(admitted) = self.admitted.take() {
            let _ = admitted.send(());
        }
    }
    async fn send(&mut self, command: EngineCommand) -> Result<()> {
        if let Some(lease) = &self.lease { lease.admit(&self.sender, command).await?; }
        else { self.sender.send(command).await?; }
        self.admit();
        Ok(())
    }
}

async fn request(kind: &str, value: &Value, commands: &mut OrderedSender) -> Result<Value> {
    if matches!(kind, "steer" | "follow_up" | "submit_queued") {
        if let Some(images) = value.get("images") {
            let images = images.as_array().ok_or("images must be an array")?;
            if !images.is_empty() {
                let text = value["message"].as_str().ok_or("message required")?.to_owned();
                crate::ai::image::validate_prompt(&text, images)?;
                let generation = if kind == "submit_queued" {
                    Some(value["sessionGeneration"].as_u64().ok_or("sessionGeneration required")?)
                } else { None };
                let follow_up = if kind == "submit_queued" {
                    value["followUp"].as_bool().ok_or("followUp boolean required")?
                } else { kind == "follow_up" };
                let (reply, rx) = oneshot::channel();
                commands.send(EngineCommand::EnqueueImages { text, images:images.clone(), follow_up, generation, reply }).await?;
                return rx.await?.map_err(Into::into);
            }
        }
    }
    if matches!(kind, "set_auto_compaction" | "set_auto_retry" | "set_steering_mode" | "set_follow_up_mode") {
        let persist = match value.get("persist") {
            None => false, Some(Value::Bool(value)) => *value, _ => return Err("persist must be boolean".into()),
        };
        if persist {
            use crate::agent::settings::Change;
            let change = match kind {
                "set_auto_compaction" => Change::AutoCompaction(value["enabled"].as_bool().ok_or("enabled must be boolean")?),
                "set_auto_retry" => Change::AutoRetry(value["enabled"].as_bool().ok_or("enabled must be boolean")?),
                _ => Change::QueueMode { follow_up: kind == "set_follow_up_mode", all: match value["mode"].as_str() {
                    Some("all") => true, Some("one-at-a-time") => false, _ => return Err("queue mode must be all or one-at-a-time".into()),
                } },
            };
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Settings { change, persist, reply }).await?;
            return rx.await?.map_err(Into::into);
        }
    }
    match kind {
        "auth_context" => {
            Ok(json!({"sessionId":value["sessionId"],"context":ox_auth::auth_store_context()?}))
        }
        "set_account_policy" | "set_auth_dispatch_policy" => {
            use crate::agent::settings::Change;
            let persist = match value.get("persist") {
                None => false,
                Some(Value::Bool(value)) => *value,
                _ => return Err("persist must be boolean".into()),
            };
            let change = if kind == "set_auth_dispatch_policy" {
                Change::AuthDispatch(serde_json::from_value(value["policy"].clone())
                    .map_err(|_| "auth dispatch policy must be capture_time or send_time")?)
            } else {
                let pin = match value.get("pinCurrent") {
                    None => false,
                    Some(Value::Bool(value)) => *value,
                    _ => return Err("pinCurrent must be boolean".into()),
                };
                if pin {
                    Change::PinCurrentAccount
                } else {
                    let policy: crate::ai::auth_policy::AccountPolicy = serde_json::from_value(value["policy"].clone())
                        .map_err(|_| "invalid account policy")?;
                    policy.validate()?;
                    Change::AuthPolicy(policy)
                }
            };
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Settings { change, persist, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "get_admission" | "resume_admission" | "cancel_admission" => {
            let session_id = admission_target(value)?;
            let admission_id = value["admissionId"].as_str().ok_or("admissionId required")?.to_owned();
            crate::agent::admission::validate_id(&admission_id)?;
            let action = match kind {
                "resume_admission" => crate::agent::admission::Action::Resume,
                "cancel_admission" => crate::agent::admission::Action::Cancel,
                _ => crate::agent::admission::Action::Read,
            };
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Admission { session_id, admission_id, action, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "list_admissions" => {
            let session_id = admission_target(value)?;
            let after = value.get("after").map(|after| after.as_str().map(str::to_owned)
                .ok_or("after must be an admission ID")).transpose()?;
            if let Some(after) = &after { crate::agent::admission::validate_id(after)?; }
            let limit = match value.get("limit") {
                None => 32,
                Some(limit) => limit.as_u64()
                    .ok_or("admission page limit must be 1..128")?.clamp(1, 128) as usize,
            };
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::ListAdmissions { session_id, after, limit, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "child_delivery" => {
            let delivery = serde_json::from_value(value["delivery"].clone())?;
            let text = value["message"].as_str().ok_or("message required")?.to_owned();
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::ChildDelivery { delivery, text, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "graph_packet"=>{
            let packet=serde_json::from_value(value["packet"].clone())?;
            let(reply,rx)=oneshot::channel();
            commands.send(EngineCommand::GraphPacket{packet,reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "human_input_reply"=>{
            let(reply,rx)=oneshot::channel();
            commands.send(EngineCommand::HumanInputReply{request:value["request"].clone(),reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "execution_decision"=>{
            let id=value["request_id"].as_str().ok_or("request_id required")?.to_owned();
            let allow=value["allow"].as_bool().ok_or("allow must be boolean")?;
            let (reply,rx)=oneshot::channel();
            commands.send(EngineCommand::DecideExecution{id,allow,reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "agent" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::AgentControl { request: value["request"].clone(), reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "bash" => {
            let command = value["command"].as_str().filter(|s| !s.trim().is_empty()).ok_or("command required")?;
            let excluded = match value.get("excludeFromContext") {
                None => false,
                Some(value) => value.as_bool().ok_or("excludeFromContext must be boolean")?,
            };
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Bash { command:command.into(), excluded, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "abort_bash" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::AbortBash { reply }).await?;
            rx.await?;
            Ok(json!({}))
        }
        "get_skills" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::GetSkills {reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "get_templates" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::GetTemplates {reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "get_commands" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::GetCommands { reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "get_entries" => {
            let since = value.get("since").map(|since| since.as_str()
                .map(str::to_owned).ok_or("since must be a string")).transpose()?;
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::GetEntries { since, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "set_template_paths" | "set_skill_paths" => {
            let paths = value["paths"].as_array().ok_or("paths must be an array")?.iter()
                .map(|path| path.as_str().map(str::to_owned).ok_or("resource paths must be strings"))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let persist = value.get("persist").is_some_and(|value| value != &Value::Bool(false));
            let (reply, rx) = oneshot::channel();
            let change = if kind == "set_skill_paths" {crate::agent::settings::Change::SkillPaths(paths)}
                else {crate::agent::settings::Change::TemplatePaths(paths)};
            commands.send(EngineCommand::Settings { change, persist, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "set_project_trust" => {
            let choice = value["choice"].as_str().ok_or("choice required")?.to_owned();
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Settings { change:crate::agent::settings::Change::Trust(choice), persist:false, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "set_transport" | "set_http_idle_timeout" => {
            let persist = value.get("persist").is_some_and(|value| value != &Value::Bool(false));
            let change = if kind == "set_transport" {
                crate::agent::settings::Change::Transport(value["transport"].as_str().ok_or("transport required")?.into())
            } else {
                let timeout = match value.get("timeoutMs") {
                    Some(Value::Null) => None,
                    Some(value) => Some(value.as_u64().ok_or("timeoutMs must be null or integer milliseconds")?),
                    None => return Err("timeoutMs required".into()),
                };
                crate::agent::settings::Change::HttpIdleTimeout(timeout)
            };
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Settings { change, persist, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "set_auto_compaction" => {
            let enabled = value["enabled"].as_bool().ok_or("enabled must be boolean")?;
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::SetCompaction { enabled, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "handoff" | "compact" if kind=="handoff" || value["method"]=="handoff" => {
            let instructions=match value.get("customInstructions") {
                None|Some(Value::Null)=>None,
                Some(Value::String(text)) if text.len()<=32*1024=>Some(text.clone()),
                _=>return Err("customInstructions must be text up to 32 KiB".into()),
            };
            let (reply,rx)=oneshot::channel();
            commands.send(EngineCommand::Handoff{instructions,reply}).await?;
            rx.await?
        }
        "compact" => {
            if value.get("method").is_some_and(|method|method!="remote") {
                return Err("compaction method must be remote or handoff".into());
            }
            let instructions = match value.get("customInstructions") {
                None | Some(Value::Null) => None,
                Some(Value::String(text)) if text.len() <= 32 * 1024 => Some(text.clone()),
                _ => return Err("customInstructions must be text up to 32 KiB".into()),
            };
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Compact { instructions, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "abort_compaction" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::AbortCompaction { reply }).await?;
            rx.await?;
            Ok(Value::Null)
        }
        "language_server"=>{
            let action:ox_protocol::ui::LanguageServerAction=serde_json::from_value(value["action"].clone())
                .map_err(|_|"invalid language-server action")?;
            let expected=serde_json::from_value(value["expected"].clone()).map_err(|_|"language server requires an exact runtime/session target")?;
            let (reply,rx)=oneshot::channel();commands.send(EngineCommand::LanguageServer{action,expected,reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "loop"=>{
            let operation=value["action"].as_str().unwrap_or("status").to_owned();
            let config=value.get("config").map(|config|serde_json::from_value(config.clone()).map_err(|_|"invalid loop configuration")).transpose()?;
            let expected=serde_json::from_value(value["expected"].clone()).map_err(|_|"loop requires an exact runtime/session target")?;
            let (reply,rx)=oneshot::channel();commands.send(EngineCommand::Loop{operation,config,expected,reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "set_cache_warming"=>{
            let policy=ox_ai::prompt_cache::Warming::requested(value["mode"].as_str().unwrap_or("off"),value["untilMs"].as_u64());
            let (reply,rx)=oneshot::channel();
            commands.send(EngineCommand::CacheWarming {policy,reply}).await?;
            Ok(rx.await?)
        }
        "set_prediction"=>{
            let enabled=value["enabled"].as_bool().ok_or("enabled must be boolean")?;
            let persist=value.get("persist").map(|value|value.as_bool().ok_or("persist must be boolean")).transpose()?.unwrap_or(false);
            let (reply,rx)=oneshot::channel();
            commands.send(EngineCommand::Settings{change:crate::agent::settings::Change::Prediction(enabled),persist,reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "btw" => {
            let question=value["question"].as_str().ok_or("side question text missing")?.to_owned();
            let (reply,rx)=oneshot::channel();
            commands.send(EngineCommand::SideQuestion{question,reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "plan" => {
            let operation=value["action"].as_str().unwrap_or("status").to_owned();
            let notes=value["notes"].as_str().map(str::to_owned);
            let document_id=match value.get("documentId") {
                None=>None,
                Some(Value::String(id)) if !id.is_empty()&&id.len()<=128=>Some(id.clone()),
                _=>return Err("documentId must be nonempty text up to 128 bytes".into()),
            };
            let expected=value.get("expected").map(|expected|serde_json::from_value(expected.clone())
                .map_err(|_|"expected must name an exact runtime and session generation")).transpose()?;
            let (reply,rx)=oneshot::channel();
            commands.send(EngineCommand::Plan{operation,notes,document_id,expected,reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "retry" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::RetryTurn { reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "abort_retry" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::AbortRetry { reply }).await?;
            rx.await?;
            Ok(Value::Null)
        }
        "set_auto_retry" => {
            let enabled = value["enabled"].as_bool().ok_or("enabled must be boolean")?;
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::SetRetry { enabled, reply }).await?;
            checked_value(rx.await?)
        }
        "set_model_role" => {
            let role=value["role"].as_str().ok_or("role required")?.to_owned();
            let model=match value.get("model") {
                Some(Value::Null)=>None,Some(Value::String(model))=>Some(model.clone()),
                _=>return Err("model must be provider/model or null".into()),
            };
            let (reply,rx)=oneshot::channel();
            commands.send(EngineCommand::Settings{change:crate::agent::settings::Change::ModelRole{role,model},persist:true,reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "set_model" | "set_thinking_level" | "set_model_thinking_level" | "cycle_thinking_level" | "cycle_model" => {
            if kind=="set_model" && value["mode"]=="compact_first" {
                if value.get("thinkingLevel").is_some(){return Err("compact_first does not combine an effort change".into());}
                if value["persist"]==true {return Err("compact-first applies to this session; save a default separately".into());}
                let (reply,rx)=oneshot::channel();
                commands.send(EngineCommand::CompactThenModel{
                    provider:value["provider"].as_str().ok_or("provider required")?.into(),
                    id:value["modelId"].as_str().ok_or("modelId required")?.into(),reply}).await?;
                return rx.await?.map_err(Into::into);
            }
            let persist=match value.get("persist") {
                None=>false,Some(Value::Bool(value))=>*value,_=>return Err("persist must be boolean".into()),
            };
            let change=if kind == "set_model_thinking_level" {
                crate::agent::settings::Change::ModelThinking {
                    key: value["modelKey"].as_str().ok_or("modelKey required")?.into(),
                    level: match value.get("level") {
                        Some(Value::Null) => None,
                        Some(Value::String(level)) => Some(level.clone()),
                        _ => return Err("level must be a string or null".into()),
                    },
                }
            } else if kind=="set_model"&&value.get("thinkingLevel").is_some() {
                crate::agent::settings::Change::ModelAndThinking{
                    provider:value["provider"].as_str().ok_or("provider required")?.into(),
                    id:value["modelId"].as_str().ok_or("modelId required")?.into(),
                    level:value["thinkingLevel"].as_str().ok_or("thinkingLevel must be bounded text")?.into(),
                }
            } else if kind=="set_model" {
                crate::agent::settings::Change::Model{
                    provider:value["provider"].as_str().ok_or("provider required")?.into(),
                    id:value["modelId"].as_str().ok_or("modelId required")?.into(),
                }
            } else if kind == "cycle_model" { crate::agent::settings::Change::CycleModel }
            else if kind == "cycle_thinking_level" { crate::agent::settings::Change::CycleThinking }
            else {crate::agent::settings::Change::Thinking(value["level"].as_str().ok_or("level required")?.into())};
            let (reply,rx)=oneshot::channel();commands.send(EngineCommand::Settings{change,persist,reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "set_steering_mode" | "set_follow_up_mode" => {
            let all = match value["mode"].as_str() {
                Some("all") => true,
                Some("one-at-a-time") => false,
                _ => return Err("queue mode must be all or one-at-a-time".into()),
            };
            let (reply,rx)=oneshot::channel();
            commands.send(EngineCommand::QueueMode { follow_up:kind == "set_follow_up_mode",all,reply }).await?;
            checked_value(rx.await?)
        }
        "submit_queued" => {
            let text = value["message"].as_str().ok_or("message required")?.to_owned();
            let generation = value["sessionGeneration"].as_u64().ok_or("sessionGeneration required")?;
            let follow_up = value["followUp"].as_bool().ok_or("followUp boolean required")?;
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::SubmitQueued {text, follow_up, generation, reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "steer" | "follow_up" => {
            let text = value["message"].as_str().ok_or("message required")?.to_owned();
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Enqueue { text, follow_up:kind == "follow_up", admission_id: None, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "clear_queue" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::ClearQueue { reply }).await?;
            checked_value(rx.await?)
        }
        "set_entry_label" => {
            let entry_id = value["entryId"]
                .as_str()
                .ok_or("entryId required")?
                .to_owned();
            let label = match value.get("label") {
                None | Some(Value::Null) => None,
                Some(Value::String(label)) => Some(label.clone()),
                Some(_) => return Err("label must be string or null".into()),
            };
            let (reply, rx) = oneshot::channel();
            commands
                .send(EngineCommand::Label {
                    entry_id,
                    label,
                    reply,
                })
                .await?;
            rx.await?.map_err(Into::into)
        }
        "fork" | "clone" => {
            let entry_id = if kind == "fork" {
                Some(
                    value["entryId"]
                        .as_str()
                        .ok_or("entryId required")?
                        .to_owned(),
                )
            } else {
                None
            };
            let (reply, rx) = oneshot::channel();
            let share_cache = kind == "fork" && value.get("shareCache").is_none_or(|v| v == true);
            commands
                .send(EngineCommand::Fork { entry_id, share_cache, reply })
                .await?;
            rx.await?
        }
        "navigate_tree" => {
            let summarize = match value.get("summarize") {
                None | Some(Value::Bool(false)) => false,
                Some(Value::Bool(true)) => true,
                Some(_) => return Err("summarize must be boolean".into()),
            };
            let entry_id = value
                .get("entryId")
                .or_else(|| value.get("targetId"))
                .and_then(Value::as_str)
                .ok_or("entryId required")?
                .to_owned();
            let label = match value.get("label") {
                None => None,
                Some(Value::String(label)) => Some(label.clone()),
                Some(_) => return Err("label must be a string".into()),
            };
            let (reply, rx) = oneshot::channel();
            if summarize {
                let instructions = value.get("customInstructions").map(|value| value.as_str().map(str::to_owned)
                    .ok_or("customInstructions must be a string")).transpose()?;
                commands.send(EngineCommand::NavigateSummary { entry_id, label, instructions, reply }).await?;
                return rx.await?;
            }
            commands
                .send(EngineCommand::Navigate {
                    entry_id,
                    label,
                    reply,
                })
                .await?;
            rx.await?
        }
        "new_session" => {
            let (reply, rx) = oneshot::channel();
            let command = match value.get("parentSession") {
                None => EngineCommand::NewSession { reply },
                Some(Value::String(parent)) if !parent.is_empty()
                    && parent.len() <= 4096 =>
                    EngineCommand::NewSessionLinked { parent_session: parent.clone(), reply },
                Some(_) => return Err("parentSession must be nonempty text up to 4096 bytes without NUL".into()),
            };
            commands.send(command).await?;
            rx.await?
        }
        "rewind_exact" => {
            let parsed=ox_protocol::ui::Intent::parse(value).map_err(|error|error.to_string())?;
            let Some(ox_protocol::ui::Intent::RewindExact {entry_id,expected,frontier})=parsed else {
                return Err("invalid exact rewind request".into());
            };
            let expected=serde_json::from_value(expected).map_err(|_|"invalid exact rewind owner")?;
            let (reply,rx)=oneshot::channel();
            commands.send(EngineCommand::RewindExact {entry_id,expected,frontier,reply}).await?;
            rx.await?.map_err(Into::into)
        }
        "rewind" => {
            let turn = value.get("turn").and_then(Value::as_u64).map(|n| n as usize);
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Rewind { turn, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "switch_session" => {
            let path = value["sessionPath"]
                .as_str()
                .ok_or("sessionPath required")?
                .into();
            let cwd = match value.get("cwdOverride") {
                None => None,
                Some(Value::String(cwd)) => Some(cwd.into()),
                Some(_) => return Err("cwdOverride must be a string".into()),
            };
            let (reply, rx) = oneshot::channel();
            commands
                .send(EngineCommand::Switch { path, cwd, reply })
                .await?;
            rx.await?
        }
        "export_jsonl" => {
            let path = value["outputPath"]
                .as_str()
                .ok_or("outputPath required")?
                .into();
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Export { path, reply }).await?;
            rx.await?
        }
        "export_html" => {
            let path = value.get("outputPath").map(|path| path.as_str().filter(|p| !p.is_empty())
                .map(std::path::PathBuf::from).ok_or("outputPath must be a nonempty string")).transpose()?;
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::ExportHtml { path, reply }).await?;
            rx.await?
        }
        "import_jsonl" => {
            let path = value["inputPath"]
                .as_str()
                .ok_or("inputPath required")?
                .into();
            let cwd = match value.get("cwdOverride").or_else(|| value.get("cwd")) {
                None => None,
                Some(Value::String(cwd)) => Some(cwd.into()),
                Some(_) => return Err("cwdOverride must be a string".into()),
            };
            let (reply, rx) = oneshot::channel();
            commands
                .send(EngineCommand::Import { path, cwd, reply })
                .await?;
            rx.await?
        }
        "delete_session" => {
            let path = value["sessionPath"]
                .as_str()
                .ok_or("sessionPath required")?
                .into();
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Delete { path, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "set_session_name" => {
            let name = value["name"].as_str().ok_or("name required")?.to_owned();
            let path = match value.get("sessionPath") {
                None => None,
                Some(Value::String(path)) => Some(path.into()),
                Some(_) => return Err("sessionPath must be a string".into()),
            };
            let (reply, rx) = oneshot::channel();
            commands
                .send(EngineCommand::Rename { name, path, reply })
                .await?;
            rx.await?.map_err(Into::into)
        }
        "get_available_models" if value.get("refresh").is_some() => {
            let refresh = value["refresh"].as_bool().ok_or("refresh must be a boolean")?;
            let report = if refresh {
                let (reply, rx) = oneshot::channel();
                commands.send(EngineCommand::Inspect { query: Query::ModelRefreshPlan, reply }).await?;
                let value = rx.await?;
                if let Some(error) = value["error"].as_str() { return Err(error.to_owned().into()); }
                let plan: crate::ai::model_refresh::Plan = serde_json::from_value(value)?;
                let report = tokio::time::timeout(std::time::Duration::from_secs(20),
                    crate::ai::model_refresh::automatic(plan.agent_dir.clone())).await
                    .unwrap_or_else(|_| json!({"status":"failed","providers":[],"error":"Model discovery timed out"}));
                Some((plan, report))
            } else { None };
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Inspect { query: Query::Models, reply }).await?;
            let mut data = rx.await?;
            if let Some((plan, report)) = report {
                data["sessionId"] = json!(plan.session_id);
                data["catalogRefresh"] = report;
            }
            Ok(data)
        }
        "get_last_assistant_text"
        | "get_fork_messages"
        | "get_available_models"
        | "get_available_thinking_levels"
        | "get_messages"
        | "get_tree"
        | "get_session_stats" => {
            let query = match kind {
                "get_last_assistant_text" => Query::LastAssistantText,
                "get_fork_messages" => Query::ForkMessages,
                "get_available_models" => Query::Models,
                "get_available_thinking_levels" => Query::ThinkingLevels,
                "get_messages" => Query::Messages,
                "get_tree" => Query::Tree,
                _ => Query::Stats,
            };
            let (reply, rx) = oneshot::channel();
            commands
                .send(EngineCommand::Inspect { query, reply })
                .await?;
            Ok(rx.await?)
        }
        "prompt" => {
            let streaming_behavior = match value.get("streamingBehavior") {
                None => None,
                Some(Value::String(mode)) if mode == "steer" => Some(StreamingBehavior::Steer),
                Some(Value::String(mode)) if mode == "followUp" => Some(StreamingBehavior::FollowUp),
                Some(_) => return Err("streamingBehavior must be steer or followUp".into()),
            };
            let images = match value.get("images") {
                None => Vec::new(),
                Some(Value::Array(images)) => images.clone(),
                Some(_) => return Err("images must be an array".into()),
            };
            let text = value["message"]
                .as_str()
                .ok_or("message required")?
                .to_owned();
            crate::ai::image::validate_prompt(&text, &images)?;
            let (reply, rx) = oneshot::channel();
            if let Some(admission_id) = value.get("admissionId") {
                let session_id = admission_target(value)?;
                let admission_id = admission_id.as_str().ok_or("admissionId must be a string")?.to_owned();
                crate::agent::admission::validate_id(&admission_id)?;
                commands.send(EngineCommand::AdmitPrompt { session_id, admission_id,
                    input: crate::agent::admission::Input::Rpc { text, images, streaming_behavior }, reply }).await?;
            } else {
                commands.send(EngineCommand::RpcPrompt { text, images, streaming_behavior, reply }).await?;
            }
            rx.await?.map_err(Into::into)
        }
        "abort" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Abort { reply }).await?;
            rx.await?;
            Ok(Value::Null)
        }
        "shutdown" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::Stop { reason: "explicit_shutdown", expected: None, reply }).await?;
            rx.await?.map_err(Into::into)
        }
        "get_sessions" => {
            let after = value.get("after").and_then(Value::as_str).map(str::to_owned);
            let limit = value
                .get("limit")
                .and_then(Value::as_u64)
                .map(|n| n.clamp(1, 200) as usize)
                .unwrap_or(100);
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::GetState { reply }).await?;
            let state = rx.await?;
            let current_id = state["sessionId"].as_str().unwrap_or_default().to_owned();
            let cwd = std::path::PathBuf::from(state["cwd"].as_str().unwrap_or_default());
            Ok(list_sessions(&cwd, &current_id, after.as_deref(), limit))
        }
        "confirm_session_selection" => {
            let session_id = value["sessionId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or("selection confirmation requires exact session ID")?;
            Ok(json!({ "sessionId": session_id, "preferenceStatus": "confirmed" }))
        }
        "get_state" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::GetState { reply }).await?;
            Ok(rx.await?)
        }
        "get_bootstrap" => {
            let (reply, rx) = oneshot::channel();
            commands.send(EngineCommand::GetBootstrap { reply }).await?;
            rx.await?.map_err(Into::into)
        }
        _ => Err(format!("unsupported bootstrap command: {kind}").into()),
    }
}

fn checked_value(value: Value) -> Result<Value> {
    if let Some(error) = value["error"].as_str() { return Err(error.to_owned().into()); }
    Ok(value)
}

fn admission_target(value: &Value) -> Result<String> {
    let session = value.get("sessionId").or_else(|| value.get("expectedSessionId"))
        .and_then(Value::as_str).filter(|id| !id.is_empty() && id.len() <= 256)
        .ok_or("sessionId is required for durable admission and must be bounded nonempty text")?;
    Ok(session.into())
}

fn list_sessions(cwd: &std::path::Path, current_id: &str, after: Option<&str>, limit: usize) -> Value {
    use std::io::{BufRead, BufReader};
    let mut dirs = Vec::new();
    if let Ok(dir) = crate::session::startup::directory(cwd) {
        if let Some(root) = dir.parent() {
            if let Ok(entries) = std::fs::read_dir(root) {
                for entry in entries.flatten() {
                    let path = entry.path();
                    if path.is_dir() {
                        dirs.push(path);
                    }
                }
            }
        }
        if dirs.is_empty() && dir.is_dir() {
            dirs.push(dir);
        }
    }
    let mut rows: Vec<(u128, String, Value)> = Vec::new();
    for dir in dirs {
        let Ok(entries) = std::fs::read_dir(&dir) else { continue };
        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() || path.extension().is_none_or(|ext| ext != "jsonl") {
                continue;
            }
            let Ok(file) = std::fs::File::open(&path) else { continue };
            let updated_ms = entry
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
                .map(|d| d.as_millis())
                .unwrap_or(0);
            let mut reader = BufReader::new(file);
            let mut line = String::new();
            if reader.read_line(&mut line).is_err() {
                continue;
            }
            let Ok(header) = serde_json::from_str::<Value>(&line) else { continue };
            if header["type"] != "session" {
                continue;
            }
            let Some(id) = header["id"].as_str().filter(|s| !s.is_empty()) else { continue };
            let session_cwd = header["cwd"].as_str().unwrap_or_default().to_owned();
            let parent = header["parentSession"].as_str().map(str::to_owned);
            let mut name = header["name"].as_str().map(str::to_owned);
            let mut first_message: Option<String> = None;
            let mut message_count = 0u64;
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
                let Ok(item) = serde_json::from_str::<Value>(&line) else { continue };
                match item["type"].as_str() {
                    Some("session_info") => {
                        if let Some(n) = item["name"].as_str().filter(|s| !s.is_empty()) {
                            name = Some(n.to_owned());
                        }
                    }
                    Some("message") => {
                        message_count += 1;
                        if first_message.is_none() && item["message"]["role"] == "user" {
                            let text = item["message"]["content"]
                                .as_str()
                                .map(str::to_owned)
                                .or_else(|| {
                                    item["message"]["content"].as_array().map(|arr| {
                                        arr.iter()
                                            .filter_map(|b| b["text"].as_str())
                                            .collect::<String>()
                                    })
                                });
                            if let Some(t) = text.filter(|s| !s.trim().is_empty()) {
                                first_message = Some(t.chars().take(160).collect());
                            }
                        }
                    }
                    _ => {}
                }
            }
            rows.push((
                updated_ms,
                id.to_owned(),
                json!({
                    "id": id,
                    "name": name,
                    "cwd": session_cwd,
                    "updatedAt": updated_ms.to_string(),
                    "current": id == current_id,
                    "firstMessage": first_message,
                    "messageCount": message_count,
                    "parentSession": parent,
                }),
            ));
        }
    }
    rows.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let start = after
        .and_then(|cursor| rows.iter().position(|(_, id, _)| id == cursor).map(|i| i + 1))
        .unwrap_or(0);
    let page: Vec<Value> = rows.iter().skip(start).take(limit).map(|(_, _, v)| v.clone()).collect();
    let next_after = if start + page.len() < rows.len() {
        rows.get(start + page.len() - 1).map(|(_, id, _)| id.clone())
    } else {
        None
    };
    json!({ "sessions": page, "nextAfter": next_after })
}

