use super::types::Query;
use crate::session::tree::Session;
use serde_json::{json, Value};

pub struct AgentState {
    pub(crate) side_questions: super::side_question::State,
    pub native_launch: Option<Value>,
    pub(crate) image_preparation: super::image_admission::State,
    pub(crate) admissions: super::admission::Ledger,
    pub(crate) drain: Option<super::drain::State>,
    pub auth_policy: crate::ai::auth_policy::AccountPolicy,
    pub auth_dispatch: crate::ai::auth_policy::DispatchPolicy,
    pub(crate) pty_tools: Option<std::sync::Arc<crate::tools::pty::PtyManager>>,
    pub(crate) mcp_tools: Option<std::sync::Arc<crate::tools::mcp::Snapshot>>,
    pub(crate) language_servers: crate::tools::lsp::Manager,
    pub(crate) diagnostics: super::diagnostics::State,
    pub(crate) observation: tokio::sync::watch::Sender<super::identity::Observation>,
    pub(crate) child_deliveries: std::collections::BTreeMap<String, String>,
    pub(crate) management_incarnation: String,
    pub(crate) management_receipts: Vec<(ox_protocol::management::Action, ox_protocol::management::Receipt)>,
    pub(crate) management_evicted: std::collections::VecDeque<(String, String)>,
    pub(crate) management_reads: std::sync::Mutex<super::management::Reads>,
    pub(crate) idle_publication:bool,
    pub(crate) deferred_commands:std::collections::VecDeque<super::types::EngineCommand>,
    pub(crate) held_commands:std::collections::VecDeque<super::types::EngineCommand>,
    pub pending_approval: Option<(String, Option<bool>)>,
    pub(crate) pending_user_input: Option<super::user_input::Pending>,
    pub tool_policy: ox_protocol::canonical::agents::ToolPolicy,
    pub subagents: super::subagents::Manager,
    pub child_limits: Option<ox_protocol::canonical::agents::Limits>,
    pub(crate) child_inputs: Option<std::sync::Arc<crate::ai::catalog::Inputs>>,
    pub(crate) child_bootstrap: Option<std::sync::Arc<super::child_bootstrap::PreparedChild>>,
    pub canonical_output: bool,
    pub session: Session,
    pub running: bool,
    pub direct_bash: bool,
    pub abort: bool,
    pub shutdown: bool,
    pub storage_jobs: tokio::task::JoinSet<()>,
    pub cwd: std::path::PathBuf,
    pub generation: u64,
    pub changing: bool,
    pub pending: Option<super::session_change::Pending>,
    pub provider_model: Option<Value>,
    pub selectable_models: bool,
    pub(crate) configured_selection: Option<crate::ai::config::Config>,
    pub(crate) catalog: crate::ai::catalog::Snapshot,
    pub(crate) pending_client: Option<(u64, Box<dyn crate::ai::client::Client>)>,
    pub(crate) pending_settings: std::collections::VecDeque<(u64, super::settings::Change, bool)>,
    pub(crate) pending_settings_error: Option<String>,
    pub(crate) served_models: Option<(u64, crate::model_identity::SubstitutionTracker)>,
    pub(crate) active_fallback: Option<Box<dyn crate::ai::client::Client>>,
    pub(crate) fallback_tried: std::collections::BTreeSet<String>,
    pub(crate) attempt_failure: Option<Value>,
    pub(crate) plan_mode: bool,
    pub(crate) plan_document: Option<super::plan::Document>,
    pub(crate) prediction_enabled:Option<bool>,
    pub(crate) looping:Option<super::looping::State>,
    pub(crate) loop_condition_running:bool,
    pub(crate) loop_custody_uncertain:bool,
    pub(crate) loop_update_pending:bool,
    pub(crate) loop_revision:u64,
    pub(crate) turn_budget: super::turn_budget::Budget,
    pub(crate) process_tools: std::sync::Arc<crate::tools::extensions::Snapshot>,
    pub(crate) session_start: Option<&'static str>,
    pub saved_defaults: Value,
    pub(crate) initial_thinking: String,
    pub(crate) initial_model_thinking: Value,
    pub queue: super::queue::Queue,
    pub(crate) resume_queued: bool,
    pub(crate) aborted_partial: Option<(String, String)>,
    pub retry: super::retry::Policy,
    pub http: crate::ai::http_settings::HttpSettings,
    pub transport: String,
    pub resources: Option<crate::resources::Config>,
    pub template_paths: Vec<String>,
    pub skill_paths: Vec<String>,
    pub retrying: bool,
    pub retry_attempt: u32,
    pub compacting: bool,
    pub pending_compaction: Option<super::compaction::Pending>,
    pub compaction_settings: crate::session::compaction::Settings,
}

impl AgentState {
    pub(crate) fn has_in_flight_work(&self) -> bool {
        self.running || self.direct_bash || self.retrying || self.compacting || self.changing
            ||self.loop_condition_running||self.loop_custody_uncertain||self.looping.as_ref().is_some_and(|job|job.active)
            || super::image_admission::busy(self)
            || self.queue.next(true).is_some() || self.pending.is_some() || self.pending_compaction.is_some()
            || self.subagents.active() || self.session.has_unresolved_custody()
            || self.session.agent_state().children.values().any(|child| child.status == ox_protocol::canonical::agents::Status::Running)
    }
    pub fn effective_tool_policy(&self) -> ox_protocol::canonical::agents::ToolPolicy {
        let policy=self.child_limits.as_ref().map_or_else(||self.tool_policy.clone(),|limits|self.tool_policy.intersect(&limits.tools));
        if self.plan_mode {policy.intersect(&ox_protocol::canonical::agents::ToolPolicy::ReadOnly)}else{policy}
    }
    pub fn new(session: Session) -> Self {
        let (plan_mode,plan_document)=super::plan::restore(&session);
        let session_start=Some(super::session_start::source(&session));
        let (observation, _) = tokio::sync::watch::channel(super::identity::Observation::new(
            session.header["id"].as_str().unwrap_or_default().into(),
            session.path.clone(),
            std::path::PathBuf::from(session.header["cwd"].as_str().unwrap_or_default()),
            0,
        ));
        Self {
            side_questions: Default::default(),
            native_launch: None,
            image_preparation: Default::default(),
            pending_user_input: None,
            admissions: super::admission::Ledger::recover(&session),
            drain: None,
            auth_policy: Default::default(),
            auth_dispatch: Default::default(),
            pty_tools: None,
            mcp_tools: None,
            language_servers: Default::default(),
            diagnostics: Default::default(),
            observation,
            child_deliveries: Default::default(),
            management_incarnation: uuid::Uuid::new_v4().to_string(),
            management_receipts: Vec::new(),
            management_evicted: std::collections::VecDeque::new(),
            management_reads: Default::default(),
            idle_publication:false,deferred_commands:std::collections::VecDeque::new(),held_commands:std::collections::VecDeque::new(),
            tool_policy: ox_protocol::canonical::agents::ToolPolicy::Inherit,
            subagents: Default::default(), child_limits: None, child_inputs: None, child_bootstrap: None, pending_approval: None,
            canonical_output: false,
            cwd: std::path::PathBuf::from(session.header["cwd"].as_str().unwrap_or_default()),
            session,
            process_tools: Default::default(),
            session_start,
            running: false,
            direct_bash: false,
            abort: false,
            shutdown: false,
            storage_jobs: tokio::task::JoinSet::new(),
            generation: 0,
            changing: false,
            pending: None,
            provider_model: None,
            selectable_models: false,
            configured_selection: None,
            catalog: Default::default(),
            pending_client: None,
            pending_settings: Default::default(),
            pending_settings_error: None,
            served_models: None,
            active_fallback: None,
            fallback_tried: Default::default(),
            attempt_failure: None,
            plan_mode, plan_document, prediction_enabled:None,
            looping:None,loop_condition_running:false,loop_custody_uncertain:false,loop_update_pending:false,loop_revision:0,
            turn_budget: Default::default(),
            saved_defaults: json!({}),
            initial_thinking: "off".into(),
            initial_model_thinking: json!({}),
            queue: Default::default(),
            resume_queued: false,
            aborted_partial: None,
            retry: Default::default(),
            http: Default::default(),
            transport: "sse".into(),
            resources: None,
            template_paths: Vec::new(),
            skill_paths: Vec::new(),
            retrying: false,
            retry_attempt: 0,
            compacting: false,
            pending_compaction: None,
            compaction_settings: crate::session::compaction::Settings::default(),
        }
    }

    pub fn observations(&self) -> tokio::sync::watch::Receiver<super::identity::Observation> {
        self.publish_identity();
        self.observation.subscribe()
    }

    pub(crate) fn publish_identity(&self) {
        self.observation.send_modify(|observation| {
            observation.session_id = self.session.header["id"].as_str().unwrap_or_default().into();
            observation.session_file = self.session.path.clone();
            observation.cwd = self.cwd.clone();
            observation.session_generation = self.generation;
        });
    }

    pub(crate) fn request_stop(&mut self, reason: &str, expected: Option<&super::identity::Expected>) -> Result<Value, String> {
        if expected.is_some_and(|expected| !expected.matches(&self.observation.borrow())) {
            return Err("stale runtime or session identity".into());
        }
        if self.shutdown {
            return Ok(self.observation.borrow().lifecycle.clone());
        }
        if reason == "idle_expiry" && self.has_in_flight_work() {
            return Err("runtime became busy before idle stop admission".into());
        }
        let receipt = json!({
            "operationId":uuid::Uuid::new_v4().to_string(),
            "runtimeIdentity":super::identity::runtime(),
            "sessionId":self.session.header["id"],"sessionGeneration":self.generation,
            "phase":"requested","reason":reason,"engineStopped":false,
            "journaled":true,
            "nativeToolCustodyPending":crate::tools::process_group::custody_pending(),
            "childCustodyUncertain":self.session.has_unresolved_custody(),
            "socketRemoved":false,"processExited":null,
        });
        self.session.record_execution("runtime_stop_requested", receipt.clone()).map_err(|error| error.to_string())?;
        self.observation.send_modify(|observation| observation.lifecycle = receipt.clone());
        self.abort = true;
        self.shutdown = true;
        Ok(receipt)
    }

    pub(crate) fn publish_stopped(&mut self, native_tool_custody_pending: usize) {
        let mut receipt = self.observation.borrow().lifecycle.clone();
        let durable = receipt["phase"] == "requested" && receipt["journaled"] == true;
        if receipt["phase"] != "requested" {
            receipt["reason"] = json!("engine_ended_without_stop_receipt");
            receipt["operationId"] = Value::Null;
        }
        receipt["runtimeIdentity"] = json!(super::identity::runtime());
        receipt["sessionId"] = self.session.header["id"].clone();
        receipt["sessionGeneration"] = json!(self.generation);
        receipt["phase"] = json!("engine_settled");
        receipt["engineStopped"] = json!(true);
        receipt["nativeToolCustodyPending"] = json!(native_tool_custody_pending);
        receipt["childCustodyUncertain"] = json!(self.session.has_unresolved_custody());
        receipt["childCustodyPending"] = json!(self.subagents.active()
            || self.session.agent_state().children.values().any(|child| child.status == ox_protocol::canonical::agents::Status::Running));
        receipt["processExited"] = Value::Null;
        receipt["journaled"] = json!(durable);
        if durable {
            if let Err(error) = self.session.record_execution("runtime_engine_settled", receipt.clone()) {
                receipt["journaled"] = json!(false);
                receipt["journalError"] = json!(error.to_string());
            }
        }
        self.observation.send_modify(|observation| observation.lifecycle = receipt.clone());
    }

    pub(crate) fn bootstrap(&self) -> Result<Value, String> {
        let frontier = self.session.canonical_frontier().ok_or("canonical snapshot unavailable")?;
        Ok(json!({"state":self.snapshot(),"stats":self.inspect(Query::Stats),
            "history":self.inspect(Query::Tree),"inflightMessages":self.session.inflight_messages(),"frontier":frontier}))
    }

    pub(crate) fn context_messages(&self) -> Vec<Value> {
        self.session.active_messages()
    }

    pub(crate) fn thinking(&self) -> String {
        let (_, recorded) = crate::session::view::configuration(&self.session);
        let has_choice = self.session.active_entries().iter().any(|entry|crate::session::view::thinking_choice(entry));
        if has_choice && recorded != "off" { return recorded; }
        let model_default = self.provider_model.as_ref().and_then(|model| {
            let key = format!("{}/{}", model["provider"].as_str()?, model["id"].as_str()?);
            self.initial_model_thinking[&key].as_str()
        });
        if !has_choice && model_default.is_none() && self.saved_defaults["defaultThinkingLevel"].as_str().is_none()
            && self.provider_model.as_ref().is_some_and(|model| model["provider"] == "openrouter") {
            return crate::ai::thinking::default_level(self.provider_model.as_ref()).into();
        }
        let level = if has_choice { recorded.as_str() }
            else { model_default.unwrap_or(self.initial_thinking.as_str()) };
        if crate::ai::thinking::validate(self.provider_model.as_ref(), level).is_ok() { level.into() }
        else { crate::ai::thinking::default_level(self.provider_model.as_ref()).into() }
    }

    pub fn snapshot(&self) -> Value {
        let (mut model, _) = crate::session::view::configuration(&self.session);
        let thinking = self.thinking();
        if model.is_null() || self.provider_model.as_ref().is_some_and(|configured| {
            configured["id"] == model["id"] && configured["provider"] == model["provider"]
        }) {
            model = self.provider_model.clone().unwrap_or(Value::Null);
        }
        let mut snapshot=json!({"runtimeIdentity":super::identity::runtime(),"lifecycle":self.observation.borrow().lifecycle,
            "canonicalFrontier":self.session.canonical_frontier(),
            "admissions":self.admissions.summary(),"isDraining":self.drain.is_some(),
            "isPreparingImages":super::image_admission::busy(self),
            "accountPolicy":self.auth_policy,"authDispatchPolicy":self.auth_dispatch,
            "hasInFlightWork":self.has_in_flight_work(),"childBootstrap":self.child_bootstrap.as_ref().map(|prepared|json!({"digest":prepared.digest,"context":prepared.data.context.mode,
                "cwd":prepared.data.root.path,"sourceSession":prepared.data.context.source_session,"sourceSequence":prepared.data.context.source_sequence,
                "sourceDigest":prepared.data.context.source_digest,"excludedInflightMessages":prepared.data.context.excluded_inflight_messages})),
            "pendingApproval":self.pending_approval.as_ref().map(|p|&p.0),"toolPolicy":self.effective_tool_policy(),"sessionId":self.session.header["id"], "isStreaming":self.running && !self.direct_bash,
            "savedDefaults":self.saved_defaults,
            "isBashRunning":self.direct_bash,
            "templatePaths":self.template_paths,
            "skillPaths":self.skill_paths,
            "transport":self.transport,"effectiveTransport":if self.transport == "websocket" {"websocket"} else {"sse"},"httpIdleTimeoutMs":self.http.idle_timeout_ms,
            "isRetrying":self.retrying,"retryAttempt":self.retry_attempt,"retryMaxAttempts":self.retry.max_retries.min(10),"autoRetryEnabled":self.retry.enabled,
            "isCompacting":self.compacting,"autoCompactionEnabled":self.compaction_settings.enabled,
            "compactionSettings":self.compaction_settings,
            "compactionSettingsError":crate::session::compaction::settings::resolve(&self.saved_defaults,
                self.provider_model.as_ref(), &self.compaction_settings).err(),
            "steeringMode":self.queue.steering_mode.as_str(),
            "followUpMode":self.queue.follow_up_mode.as_str(),
            "sessionGeneration":self.generation,"isChangingSession":self.changing,
            "cwd":self.cwd,"model":model,"thinkingLevel":thinking,
            "sessionName":crate::session::naming::name(&self.session),
            "sessionFile":self.session.path, "messageCount":self.session.active_messages().len()});
        snapshot["autoCompactionThresholdTokens"] = json!(super::auto_compaction::threshold_tokens(self));
        snapshot["planMode"]=json!(self.plan_mode);
        snapshot["planDocument"]=json!(self.plan_document);
        snapshot["predictionEnabled"]=json!(super::prediction::enabled(self));
        snapshot["cacheWarming"]=self.side_questions.warming_state();
        snapshot["loopState"]=super::looping::snapshot(self);
        snapshot["turnBudget"]=self.turn_budget.value();
        snapshot["pendingSettings"]=json!(self.pending_settings.iter().map(|(_,change,persist)|super::settings::queued_value(change,*persist)).collect::<Vec<_>>());
        snapshot["pendingSettingsError"]=json!(self.pending_settings_error);
        snapshot["credentialKind"]=json!(self.session.active_entries().iter().rev().find(|entry|entry["type"]=="credential_kind").and_then(|entry|entry.get("kind")));
        snapshot["configuredThinking"]=json!(if super::auto_thinking::configured(self) {"auto"} else {thinking.as_str()});
        if let Some(launch)=&self.native_launch {
            snapshot["nativeLaunch"]=launch.clone();
            snapshot["nativeLaunchReceipt"]=json!({"createdOwnerId":super::identity::runtime().instance_id});
        }
        snapshot
    }

    pub fn inspect(&self, query: Query) -> Value {
        let mut data = match query {
            Query::LastAssistantText => {
                let entries = self.session.active_entries();
                let text = entries.iter().rev().find(|entry| entry["type"] == "message" && entry["message"]["role"] == "assistant")
                    .map(|entry| {
                        let content = &entry["message"]["content"];
                        content.as_str().map(str::to_owned).unwrap_or_else(|| content.as_array().map(|blocks|
                            blocks.iter().filter(|block| block["type"] == "text").filter_map(|block| block["text"].as_str()).collect::<Vec<_>>().join("")
                        ).unwrap_or_default())
                    });
                json!({"text":text})
            }
            Query::ForkMessages => crate::session::fork::messages(&self.session),
            Query::Queue => self.queue.snapshot(),
            Query::ModelControl => {
                #[cfg(unix)]
                let source=self.session.model_control_source(&self.cwd).ok();
                #[cfg(not(unix))]
                let source:Option<Value>=None;
                let mut catalog = self.inspect(Query::Models);
                if let Some(models) = catalog["models"].as_array_mut() {
                    for model in models {
                        *model = json!({
                            "provider": model["provider"],
                            "id": model["id"],
                            "name": model["name"],
                        });
                    }
                }
                json!({"sessionId":self.session.header["id"],"sessionGeneration":self.generation,
                    "source":source,"model":self.snapshot()["model"],"catalog":catalog,
                    "modelControlRevision":super::settings::model_control_revision(self),
                    "thinkingLevel":self.thinking(),"compactionSettings":self.compaction_settings,
                    "idle":!self.has_in_flight_work() && !self.changing})
            },
            Query::Models => {
                let mut catalog = if self.selectable_models {
                    self.catalog.value()
                } else { json!({"models":self.provider_model.iter().cloned().collect::<Vec<_>>(),"catalogError":null}) };
                let stored_speed=self.resources.as_ref().map(|config|crate::ai::speed::load(&config.agent_dir)).transpose();
                let evaluations = self.resources.as_ref().map_or_else(Vec::new, |config| {
                    crate::ai::model_evaluations::load(&config.agent_dir)
                });
                if let Err(error)=&stored_speed {catalog["speedWarning"]=json!(error);}
                if let Some(models)=catalog["models"].as_array_mut() {
                    for model in models {
                        if let (Some(provider),Some(id))=(model["provider"].as_str(),model["id"].as_str()) {
                            let speed=match &stored_speed {
                                Ok(Some(store))=>store.read(provider,id,None),
                                Ok(None)=>crate::ai::speed::read(provider,id),
                                Err(_)=>None,
                            };
                            let model_evaluations: Vec<_> = evaluations
                                .iter()
                                .filter(|evaluation| evaluation.provider == provider && evaluation.model == id)
                                .collect();
                            let lanes=match &stored_speed {
                                Ok(Some(store))=>store.lanes(provider,id),
                                Ok(None)=>crate::ai::speed::lanes(provider,id),
                                Err(_)=>vec![],
                            };
                            if let Some(speed)=speed {model["speed"]=speed;}
                            if !lanes.is_empty(){model["speedLanes"]=json!(lanes);}
                            if !model_evaluations.is_empty() {
                                model["evaluations"] = json!(model_evaluations);
                            }
                        }
                    }
                }
                catalog["modelRoles"]=self.saved_defaults["modelRoles"].clone();
                catalog["modelRoleFacts"]=super::model_roles::presentation(self);
                if let Some(config) = &self.resources {
                    match crate::ai::recent_models::load(&config.agent_dir) {
                        Ok(recent)=>catalog["recentModels"]=json!(recent),
                        Err(error)=>catalog["recentModelsWarning"]=json!(error),
                    }
                }
                catalog
            },
            Query::ModelRefreshPlan => {
                if (!self.selectable_models && self.configured_selection.is_none()) || self.child_inputs.is_some() || self.child_bootstrap.is_some() {
                    json!({"error":"This session does not own a refreshable model catalog"})
                } else {
                    match self.resources.clone().map(Ok).unwrap_or_else(|| crate::resources::Config::from_env(&self.cwd)) {
                        Ok(config) => json!(crate::ai::model_refresh::Plan {
                            agent_dir: config.agent_dir,
                            session_id: self.session.header["id"].as_str().unwrap_or_default().to_owned(),
                            session_generation: self.generation,
                        }),
                        Err(error) => json!({"error":error}),
                    }
                }
            },
            Query::ThinkingLevels => {
                let mut levels=crate::ai::thinking::levels(self.provider_model.as_ref());
                if super::auto_thinking::available(self).is_ok(){levels.push("auto");}
                json!({"levels":levels})
            }
            Query::Messages => json!({"messages":self.session.active_messages()}),
            Query::Entries => {
                json!({"entries":self.session.entries(), "leafId":self.session.leaf_id()})
            }
            Query::Stats => crate::session::view::stats(&self.session),
            Query::Tree => crate::session::view::tree(&self.session),
        };
        data["sessionGeneration"] = json!(self.generation);
        data
    }
}

