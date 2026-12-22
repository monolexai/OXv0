use super::{
    state::AgentState,
    types::{EngineCommand, EngineEvent},
};
use crate::ai::client::Client;
use serde_json::json;
use tokio::sync::mpsc;

pub const CAPACITY: usize = 128;

pub async fn run(
    mut state: AgentState,
    client: impl Client,
    commands: mpsc::Receiver<EngineCommand>,
    output: mpsc::Sender<EngineEvent>,
) {
    let (mut commands, relay) = super::image_admission::relay(&mut state, commands);
    let mut client: Box<dyn Client> = Box::new(client);
    state.selectable_models = client.selectable();
    crate::ai::catalog::restore(&mut client, &state.session);
    state.configured_selection = client.configured_selection();
    state.provider_model = client.model();
    if let Ok(settings) = crate::session::compaction::settings::resolve(&state.saved_defaults,
        state.provider_model.as_ref(), &state.compaction_settings) { state.compaction_settings = settings; }
    let mut bound_generation = state.generation;
    if let Err(error) = super::admission::queue_carried(&mut state) { eprintln!("carried admission queueing failed: {error}"); }
    loop {
        super::drain::poll(&mut state);
        super::settings::apply_pending(&mut state);
        release_held(&mut state);
        if state.shutdown { break; }
        if let Err(error)=state.subagents.drain(&mut state.session) { eprintln!("agent persistence failed: {error}"); state.shutdown=true; break; }
        super::looping::tick(&mut state,&mut commands,&output).await;
        if state.shutdown {break;}
        state.idle_publication=true;
        let published=!state.canonical_output || flush_canonical(&mut state,&mut commands,&output).await;
        state.idle_publication=false;
        if !published {break;}
        let drain_deadline = super::drain::deadline(&state);
        let loop_deadline=super::looping::wake(&state);
        let command = if let Some(command)=state.deferred_commands.pop_front(){command}else if state.resume_queued && state.queue.next(true).is_some() && !super::image_admission::busy(&state) {
            state.resume_queued = false;
            EngineCommand::ResumeQueued
        } else {
            if !super::image_admission::busy(&state) { state.resume_queued = false; }
            tokio::select! {
                command = commands.recv() => { let Some(command)=command else {break;}; command }
                () = async {if let Some(deadline)=loop_deadline {tokio::time::sleep_until(deadline).await;}else{std::future::pending::<()>().await;}}=>continue,
                () = async {
                    if let Some(deadline) = drain_deadline { tokio::time::sleep_until(deadline).await; }
                    else { std::future::pending::<()>().await; }
                } => { super::drain::poll(&mut state); continue; }
                _ = state.storage_jobs.join_next(), if !state.storage_jobs.is_empty() => continue,
                update = state.subagents.updates.recv() => {
                    if let Some(update)=update {
                        if let Err(error)=state.subagents.apply(&mut state.session,update){eprintln!("agent persistence failed: {error}");break;}
                        if state.canonical_output && !flush_canonical(&mut state,&mut commands,&output).await {break;}
                    }
                    continue;
                }
            }
        };
        let command = match command {
            command @ (EngineCommand::SideCompleted { .. } | EngineCommand::SideReceipt { .. } | EngineCommand::CacheWarming { .. } | EngineCommand::CacheWarmDue { .. }) => {
                control(&mut state, Some(command));
                continue;
            }
            EngineCommand::DiagnosticReady { report } => {
                super::diagnostics::complete(&mut state, report);
                continue;
            }
            EngineCommand::PreparedImages { id, result } => {
                super::image_admission::complete(&mut state, id, result);
                continue;
            }
            EngineCommand::CommandsClosed => EngineCommand::Shutdown,
            command => command,
        };
        let Some(command) = super::image_admission::guard(&mut state, command) else { continue; };
        super::looping::before_command(&mut state,&command);
        if client.selectable() && bound_generation != state.generation && state.child_bootstrap.is_none() {
            client = crate::ai::catalog::initial().unwrap_or_else(|_| Box::new(crate::ai::catalog::Selectable::default()));
            bound_generation = state.generation;
        }
        if let Some((generation, prepared)) = state.pending_client.take() {
            if generation == state.generation { client = prepared; }
        }
        let metadata_changed = client.model() != state.provider_model;
        crate::ai::catalog::restore_changed(&mut client, &state.session, metadata_changed);
        state.configured_selection = client.configured_selection();
        state.provider_model = client.model();
        if let Ok(settings) = crate::session::compaction::settings::resolve(&state.saved_defaults,
            state.provider_model.as_ref(), &state.compaction_settings) { state.compaction_settings = settings; }
        if matches!(&command,EngineCommand::ExternalPrompt{..}) {
            control(&mut state,Some(command));
            continue;
        }
        if let EngineCommand::GraphPacket{packet,reply}=command {
            let result=state.subagents.graph_from_parent(&mut state.session,packet);
            let _=reply.send(result);
            if state.canonical_output && !flush_canonical(&mut state,&mut commands,&output).await {break;}
        }else if let EngineCommand::AgentControl { request, reply } = command {
            let result=if let Some(result)=super::management::dispatch(&mut state,&request) { result }
                else {super::subagents::execute(&mut state,&mut commands,&output,request).await};
            if state.canonical_output && !flush_canonical(&mut state,&mut commands,&output).await {
                let _=reply.send(Err("agent output closed".into())); break;
            }
            let _=reply.send(result);
        } else if let EngineCommand::NavigateSummary { entry_id, label, instructions, reply } = command {
            super::branch_summary::stage(&mut state, &client, &mut commands, &output, entry_id, label, instructions, reply).await;
        } else if let EngineCommand::Bash { command, excluded, reply } = command {
            if !state.effective_tool_policy().allows("bash") {let _=reply.send(Err("bash refused by runtime tool policy".into()));continue;}
            state.running = true;
            state.direct_bash = true;
            state.abort = false;
            let result = super::bash::run(&mut state, &mut commands, &output, command, excluded).await;
            let cancelled = state.abort || result.as_ref().is_ok_and(|data| data["cancelled"] == true);
            state.running = false;
            state.direct_bash = false;
            let _ = emit_raw(&mut state, &mut commands, &output, EngineEvent::BashEnd { cancelled }).await;
            let _ = reply.send(result);
        } else if matches!(command, EngineCommand::Prompt { .. } | EngineCommand::RpcPrompt { .. } | EngineCommand::PreparedPrompt { .. }) {
            let (text, images, reply, prepared) = match command {
                EngineCommand::Prompt { text, images, reply } =>
                    (text, images, super::types::PromptReply::InProcess(reply), false),
                EngineCommand::RpcPrompt { text, images, reply, .. } =>
                    (text, images, super::types::PromptReply::Rpc(reply), false),
                EngineCommand::PreparedPrompt { text, images, reply } => (text, images, reply, true),
                _ => unreachable!("prompt commands only"),
            };
            let origin=state.child_limits.is_none().then(|| ox_protocol::prompt::PromptOrigin {
                message_id:uuid::Uuid::new_v4().to_string(),
                sender_kind:ox_protocol::prompt::SenderKind::Human,
                sender_id:"human:local".into(),
                session_id:state.session.header["id"].as_str().unwrap_or("").into(),
            });
            let text = if prepared { text } else {
                match state.resources.as_ref().map(|config|
                    crate::resources::admission::expand_with_skill_paths(&text, &state.cwd, config, &state.template_paths, &state.skill_paths)).transpose() {
                    Ok(expanded) => expanded.unwrap_or(text),
                    Err(error) => { let _ = reply.send(Err(error)); continue; }
                }
            };
            if let Err(error) = crate::ai::image::validate_prompt(&text, &images) {
                let _ = reply.send(Err(error));
                continue;
            }
            if let Err(error) = super::provider::validate(&state.session, &client) {
                let _ = reply.send(Err(error));
                continue;
            }
            if !prepared && !images.is_empty() {
                let ready_text = text.clone();
                super::image_admission::stage(&mut state, text, images, Box::new(move |_, result| {
                    match result {
                        Ok(images) => Some(EngineCommand::PreparedPrompt { text: ready_text, images, reply }),
                        Err(error) => { let _ = reply.send(Err(error)); None }
                    }
                }));
                continue;
            }
            if let Err(error) = super::provider::prepare(&mut state, &client) {
                let _ = reply.send(Err(error));
                continue;
            }
            let accepted = match super::admission::start_immediate(&mut state, text, images, origin) {
                Ok(receipt) => receipt,
                Err(error) => { reply.send(Err(error)); continue; }
            };
            state.running = true;
            state.abort = false;
            match reply {
                super::types::PromptReply::InProcess(reply) => { let _ = reply.send(Ok(())); }
                super::types::PromptReply::Rpc(reply) => { let _ = reply.send(Ok(json!({"disposition":"started",
                    "admissionId":accepted["admissionId"],"admission":accepted}))); }
            }
            let result = super::turn::run(&mut state, &client, &mut commands, &output, false).await;
            state.running = false;
            record_user_abort(&mut state, &result);
            if let Err(error) = super::admission::finish(&mut state, result.as_ref().err().map(String::as_str)) {
                eprintln!("admission settlement failed: {error}"); state.shutdown = true;
            }
            if let Err(error) = super::admission::queue_carried(&mut state) { eprintln!("carried admission queueing failed: {error}"); }
            if state.shutdown {
                break;
            }
            let (message, error) = match result {
                Ok(message) => (message, None),
                Err(error) => (None, Some(error)),
            };
            let predict=error.is_none()&&message.as_ref().is_some_and(|message|message["stopReason"]=="stop");
            super::looping::settled(&mut state,error.is_none()&&message.as_ref().is_none_or(|message|!matches!(message["stopReason"].as_str(),Some("error"|"aborted"))));
            if !emit(
                &mut state,
                &mut commands,
                &output,
                EngineEvent::End { message, error },
            )
            .await
            {
                break;
            }
            if predict {super::prediction::after_turn(&mut state,&client,&mut commands,&output).await;}
        } else if let EngineCommand::SideQuestion {question,reply}=command {
            if question.trim().is_empty() {state.side_questions.recall(reply,state.session.previous_side.as_ref());}
            else {super::side_question::start_idle(&mut state,&client,&mut commands,&output,question,reply).await;}
        } else if let EngineCommand::Handoff {instructions,reply}=command {
            super::handoff::run(&mut state,&client,&mut commands,&output,instructions,reply).await;
        } else if let EngineCommand::CompactThenModel {provider,id,reply}=command {
            super::model_transition::run(&mut state,&client,&mut commands,&output,provider,id,reply).await;
        } else if let EngineCommand::RetryTurn { reply } = command {
            let admitted = super::retry::manual_admission(&state);
            if let Err(error) = admitted { let _=reply.send(Err(error)); continue; }
            if let Err(error) = super::provider::prepare(&mut state,&client) {
                let _=reply.send(Err(error)); continue;
            }
            let replay=match super::retry::recover_manual(&mut state) {
                Ok(replay)=>replay,Err(error)=>{let _=reply.send(Err(error));continue;}
            };
            if let Err(error) = state.session.record_execution("manual_retry",json!({"generation":state.generation})) {
                let _=reply.send(Err(error.to_string())); continue;
            }
            state.running = true; state.abort = false;
            let _=reply.send(Ok(json!({"disposition":"started","sessionGeneration":state.generation})));
            let result = super::turn::run_with_replay(&mut state,&client,&mut commands,&output,false,replay).await;
            state.running = false;
            record_user_abort(&mut state,&result);
            let (message,error)=match result {Ok(message)=>(message,None),Err(error)=>(None,Some(error))};
            let predict=error.is_none()&&message.as_ref().is_some_and(|message|message["stopReason"]=="stop");
            super::looping::settled(&mut state,error.is_none()&&message.as_ref().is_none_or(|message|!matches!(message["stopReason"].as_str(),Some("error"|"aborted"))));
            if !emit(&mut state,&mut commands,&output,EngineEvent::End{message,error}).await {break;}
            if predict {super::prediction::after_turn(&mut state,&client,&mut commands,&output).await;}
        } else if matches!(command, EngineCommand::ResumeQueued) {
            let result = match super::provider::prepare(&mut state, &client) {
                Ok(()) => {
                    state.running = true;
                    state.abort = false;
                    super::turn::run(&mut state, &client, &mut commands, &output, true).await
                }
                Err(error) => Err(error),
            };
            state.running = false;
            record_user_abort(&mut state, &result);
            if let Err(error) = super::admission::finish(&mut state, result.as_ref().err().map(String::as_str)) {
                eprintln!("admission settlement failed: {error}"); state.shutdown = true;
            }
            if let Err(error) = super::admission::queue_carried(&mut state) { eprintln!("carried admission queueing failed: {error}"); }
            let (message, error) = match result {
                Ok(message) => (message, None),
                Err(error) => (None, Some(error)),
            };
            let predict=error.is_none()&&message.as_ref().is_some_and(|message|message["stopReason"]=="stop");
            super::looping::settled(&mut state,error.is_none()&&message.as_ref().is_none_or(|message|!matches!(message["stopReason"].as_str(),Some("error"|"aborted"))));
            if state.shutdown || !emit(&mut state, &mut commands, &output,
                EngineEvent::End { message, error }).await { break; }
            if predict {super::prediction::after_turn(&mut state,&client,&mut commands,&output).await;}
        } else {
            control(&mut state, Some(command));
        }
        if state.shutdown {
            break;
        }
        while !state.shutdown && (state.pending.is_some() || state.pending_compaction.is_some()) {
            if state.pending.is_some() {
                super::compaction::cancel_pending(&mut state, "Compaction cancelled by session change");
                apply_pending(&mut state, &mut commands, &output).await;
            } else {
                super::compaction::run_pending(&mut state, &client, &mut commands, &output).await;
            }
        }
        if state.shutdown {
            break;
        }
    }
    commands.close();
    relay.abort();
    let _ = relay.await;
    super::image_admission::shutdown(&mut state).await;
    state.subagents.shutdown(&mut state.session).await;
    if let Err(error) = super::tool_resources::shutdown(&mut state).await {
        eprintln!("tool resource shutdown failed: {error}");
    }
    let custody_pending = crate::tools::process_group::wait_for_custody(std::time::Duration::from_secs(2)).await;
    state.publish_stopped(custody_pending);
}

fn record_user_abort(state: &mut AgentState, result: &Result<Option<serde_json::Value>, String>) {
    if result.as_ref().is_err_and(|error| ox_wire::aborted::is_abort(error)) && state.abort && !state.shutdown {
        if let Err(error) = super::response::record_abort(state) {
            eprintln!("aborted turn record failed: {error}");
            state.shutdown = true;
        }
    }
    state.aborted_partial = None;
}

pub(super) async fn emit(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    event: EngineEvent,
) -> bool {
    super::drain::poll(state);
    if let Err(error)=state.subagents.drain(&mut state.session) {
        eprintln!("agent persistence failed: {error}");state.shutdown=true;return false;
    }
    if !state.canonical_output {
        while state.session.take_canonical_output().is_some() {}
        return emit_raw(state,commands,output,event).await;
    }
    if let Err(error)=state.session.capture_event(&event) {
        eprintln!("canonical persistence failed: {error}");
        state.shutdown=true; return false;
    }
    if !flush_canonical(state,commands,output).await {return false;}
    emit_raw(state,commands,output,event).await
}

pub(super) async fn flush_canonical(state:&mut AgentState,commands:&mut mpsc::Receiver<EngineCommand>,output:&mpsc::Sender<EngineEvent>)->bool {
    while let Some(bytes)=state.session.take_canonical_output(){
        let event=if bytes.is_empty(){EngineEvent::CanonicalReplayEnd}else{EngineEvent::Canonical(bytes)};
        if !emit_raw(state,commands,output,event).await{return false;}
    }
    true
}

async fn emit_raw(state:&mut AgentState,commands:&mut mpsc::Receiver<EngineCommand>,output:&mpsc::Sender<EngineEvent>,event:EngineEvent)->bool {
    let durable=matches!(&event,EngineEvent::Canonical(_)|EngineEvent::CanonicalReplayEnd);
    loop {
        tokio::select! {
            permit = output.reserve() => match permit {
                Ok(permit) => { permit.send(event); return true; }
                Err(_) => { state.shutdown = true; return false; }
            },
            command = commands.recv() => {
                if state.idle_publication && !matches!(&command,Some(EngineCommand::Abort{..}|EngineCommand::Shutdown|EngineCommand::CommandsClosed|EngineCommand::Stop{..}|EngineCommand::GraphPacket{..}|EngineCommand::DecideExecution{..}|EngineCommand::HumanInputReply{..})|None){
                    if let Some(command)=command {state.deferred_commands.push_back(command);}
                }else{control(state, command);}
                if state.shutdown || (!durable && state.running && state.abort) { return false; }
            }
        }
    }
}

fn blocked(state:&AgentState,command:&EngineCommand)->bool{
    match command {
        EngineCommand::Delete{..}|EngineCommand::NewSession{..}|EngineCommand::NewSessionLinked{..}|EngineCommand::Fork{..}
            |EngineCommand::Navigate{..}|EngineCommand::Switch{..}|EngineCommand::Import{..}=>!state.storage_jobs.is_empty(),
        EngineCommand::Rewind{..}=>state.has_in_flight_work(),
        EngineCommand::Settings{..}=>state.changing,
        _=>super::image_admission::busy(state),
    }
}

fn release_held(state:&mut AgentState){
    while state.storage_jobs.try_join_next().is_some() {}
    let mut kept=std::collections::VecDeque::with_capacity(state.held_commands.len());
    while let Some(command)=state.held_commands.pop_front() {
        if blocked(state,&command) {kept.push_back(command);} else {state.deferred_commands.push_back(command);}
    }
    state.held_commands=kept;
}

fn abort_deferred(state:&mut AgentState,only_bash:bool){
    state.deferred_commands.extend(std::mem::take(&mut state.held_commands));
    let mut kept=std::collections::VecDeque::with_capacity(state.deferred_commands.len());
    while let Some(command)=state.deferred_commands.pop_front() {
        match command {
            EngineCommand::Prompt{reply,..} if !only_bash=>{let _=reply.send(Err("prompt aborted before admission".into()));},
            EngineCommand::RpcPrompt{reply,..} | EngineCommand::AdmitPrompt{reply,..} if !only_bash=>{let _=reply.send(Err("prompt aborted before admission".into()));},
            EngineCommand::PreparedPrompt{reply,..} if !only_bash=>{let _=reply.send(Err("prompt aborted before admission".into()));},
            EngineCommand::Bash{reply,..}=>{let _=reply.send(Err("shell aborted before admission".into()));},
            EngineCommand::NavigateSummary{reply,..} if !only_bash=>{let _=reply.send(Err("summary aborted before admission".into()));},
            other=>kept.push_back(other),
        }
    }
    state.deferred_commands=kept;
}

pub(super) fn control(state: &mut AgentState, command: Option<EngineCommand>) {
    let command = match command {
        Some(EngineCommand::SideCompleted {id,result}) => {
            state.side_questions.complete(id,result);
            return;
        }
        Some(EngineCommand::CacheWarming { policy, reply }) => {
            let value=super::side_question::set_warming(state,policy);
            let _=reply.send(value);
            return;
        }
        Some(EngineCommand::CacheWarmDue { generation, token }) => {
            super::side_question::warm_due(state,generation,token);
            return;
        }
        Some(EngineCommand::SideReceipt { session, event, mut receipt, acknowledge }) => {
            if event == "cache_warm_usage" { super::side_question::warm_finished(state,&receipt); }
            let result = if state.session.header["id"] == session && !state.shutdown {
                receipt["sessionId"] = json!(session);
                receipt["sessionGeneration"] = json!(state.generation);
                state.session.record_execution(event, receipt).map_err(|e| e.to_string())
            } else { Err("Side question owner ended".into()) };
            let _ = acknowledge.send(result);
            return;
        }
        Some(EngineCommand::DiagnosticReady { report }) => {
            super::diagnostics::complete(state, report);
            return;
        }
        Some(EngineCommand::PreparedImages { id, result }) => {
            super::image_admission::complete(state, id, result);
            return;
        }
        Some(EngineCommand::CommandsClosed) => Some(EngineCommand::Shutdown),
        Some(command) => match super::image_admission::guard(state, command) {
            Some(command) => Some(command), None => return,
        },
        None => None,
    };
    super::drain::poll(state);
    if let Err(error)=state.subagents.drain(&mut state.session) {
        eprintln!("agent persistence failed: {error}");state.shutdown=true;return;
    }
    while state.storage_jobs.try_join_next().is_some() {}
    if command.as_ref().is_some_and(|command| match command {
        EngineCommand::AdmitPrompt { .. } | EngineCommand::RpcPrompt { .. } | EngineCommand::Enqueue { .. }
        | EngineCommand::SubmitQueued { .. } | EngineCommand::EnqueueImages { .. } | EngineCommand::ExternalPrompt { .. }
        | EngineCommand::Label { .. } | EngineCommand::Export { .. } | EngineCommand::ExportHtml { .. }
        | EngineCommand::Delete { .. } | EngineCommand::Rename { .. } => state.changing,
        EngineCommand::ChildDelivery { .. } => state.changing || state.compacting,
        EngineCommand::Admission { action, .. } => state.changing && *action != super::admission::Action::Read,
        EngineCommand::LanguageServer { action: ox_protocol::ui::LanguageServerAction::Start { .. }, .. } => state.changing,
        EngineCommand::Plan { operation, .. } => operation != "status" && (state.running || state.changing),
        _ => false,
    }) {
        state.deferred_commands.push_back(command.expect("checked command"));
        return;
    }
    if let Some(command)=&command {super::looping::before_command(state,command);}
    match command {
        Some(EngineCommand::Loop{operation,config,expected,reply})=>{
            let result=if expected.matches(&state.observation.borrow()) {super::looping::command(state,&operation,config)}
                else {Err("loop session changed; refresh its state".into())};
            let _=reply.send(result);
        },
        Some(EngineCommand::LanguageServer{action,expected,reply})=>{
            let result=if expected.matches(&state.observation.borrow()) {super::language_server::command(state,action)}
                else {Err("language-server session changed; refresh its state".into())};
            let _=reply.send(result);
        },
        Some(EngineCommand::AdmitPrompt { session_id, admission_id, input, reply }) => {
            let prepared = (|| {
                super::admission::validate_target(state, &session_id)?;
                if let Some(receipt) = super::admission::prior_receipt(state, &admission_id, &input)? {
                    return Ok(Err(receipt));
                }
                super::admission::prepare_input(state, &input).map(Ok)
            })();
            match prepared {
                Err(error) => { let _ = reply.send(Err(error)); }
                Ok(Err(receipt)) => { let _ = reply.send(Ok(receipt)); }
                Ok(Ok(mut prepared)) if !prepared.images.is_empty() => {
                    super::image_admission::stage(state, prepared.text.clone(), prepared.images.clone(), Box::new(move |state, result| {
                        let result = result.and_then(|images| {
                            prepared.images = images;
                            super::admission::validate_target(state, &session_id)?;
                            super::admission::commit_prepared(state, admission_id, input, prepared)
                        });
                        let _ = reply.send(result);
                        None
                    }));
                }
                Ok(Ok(prepared)) => {
                    let _ = reply.send(super::admission::commit_prepared(state, admission_id, input, prepared));
                }
            }
        }
        Some(EngineCommand::Admission { session_id, admission_id, action, reply }) => {
            let result = super::admission::validate_target(state, &session_id)
                .and_then(|()| super::admission::change(state, &admission_id, action));
            let _ = reply.send(result);
        }
        Some(EngineCommand::ListAdmissions { session_id, after, limit, reply }) => {
            let result = super::admission::validate_target(state, &session_id)
                .and_then(|()| super::admission::list(state, after.as_deref(), limit));
            let _ = reply.send(result);
        }
        Some(EngineCommand::Drain { expected, policy, deadline_ms, reply }) => {
            let result=super::drain::admit(state, expected, policy, deadline_ms);
            if result.is_ok(){super::looping::draining(state);}
            let _ = reply.send(result);
        }
        Some(EngineCommand::GetCanonicalTarget { expected, reply }) => {
            let result = if expected.matches(&state.observation.borrow()) {
                crate::tui_bridge::replay::Target::capture(&state.session, expected)
            } else { Err("stale runtime or session identity".into()) };
            let _ = reply.send(result);
        }
        Some(EngineCommand::ChildDelivery { delivery, text, reply }) => {
            let result = (|| {
                if state.child_limits.is_none() || delivery.session_id != state.session.header["id"].as_str().unwrap_or("")
                    || delivery.attempt_id != state.subagents.scope.attempt {
                    return Err("foreign child delivery session or attempt".into());
                }
                if delivery.delivery_id.is_empty() || delivery.delivery_id.len() > 256 || text.len() > 1024 * 1024 {
                    return Err("invalid bounded child delivery".into());
                }
                if let Some(old) = state.child_deliveries.get(&delivery.delivery_id) {
                    return if old == &text { Ok(json!({"replayed":true})) } else { Err("delivery ID conflicts with accepted text".into()) };
                }
                let id = delivery.delivery_id.clone();
                let result = state.queue.push_delivery(text.clone(), delivery)?;
                state.child_deliveries.insert(id, text);
                Ok(result)
            })();
            let _ = reply.send(result);
        }
        Some(EngineCommand::GraphPacket{packet,reply})=>{let _=reply.send(state.subagents.graph_from_parent(&mut state.session,packet));}
        Some(EngineCommand::HumanInputReply{request,reply})=>{let _=reply.send(super::user_input::from_parent(state,request));}
        Some(EngineCommand::DecideExecution{id,allow,reply})=>{let _=reply.send(super::execution::decide(state,&id,allow));}
        Some(EngineCommand::AgentControl { request, reply }) => {
            if let Some(result)=super::management::dispatch(state,&request) {
                let _=reply.send(result);
                return;
            }
            match super::subagents::parse(state,request.clone()) {
                Ok(super::subagents::Request::Wait{child_id,timeout_ms})=>state.subagents.wait_while_busy(&state.session,child_id,timeout_ms,reply),
                Ok(super::subagents::Request::Receive{timeout_ms:Some(wait),..}) if wait>0=>state.deferred_commands.push_back(EngineCommand::AgentControl{request,reply}),
                Ok(request)=>{let ceiling=state.effective_tool_policy();let result=state.subagents.request(&mut state.session,&state.cwd,request,ceiling);let _=reply.send(result);}
                Err(error)=>{let _=reply.send(Err(error));}
            }
        }
        Some(EngineCommand::SideQuestion { question, reply }) => {
            super::side_question::start_busy(state, question, reply);
        }
        Some(command @ (EngineCommand::NavigateSummary { .. } | EngineCommand::Bash { .. }
            | EngineCommand::Handoff { .. } | EngineCommand::RetryTurn { .. } | EngineCommand::CompactThenModel { .. }
            | EngineCommand::Prompt { .. } | EngineCommand::PreparedPrompt { .. })) => state.deferred_commands.push_back(command),
        Some(EngineCommand::AbortBash { reply }) => {
            abort_deferred(state,true);
            if state.direct_bash { state.abort = true; }
            let _ = reply.send(());
        }
        Some(EngineCommand::GetSkills { reply }) => super::resources::catalog(state, reply, false),
        Some(EngineCommand::GetTemplates { reply }) => super::resources::catalog(state, reply, true),
        Some(EngineCommand::GetCommands { reply }) => super::resources::commands(state, reply),
        Some(EngineCommand::GetEntries { since, reply }) => {
            let entries = state.session.entries();
            let result = match since {
                None => Ok(entries),
                Some(since) => entries.iter().position(|entry| entry["id"] == since)
                    .map(|index| &entries[index + 1..])
                    .ok_or_else(|| format!("Entry not found: {since}")),
            }.map(|entries| json!({"entries":entries,"leafId":state.session.leaf_id(),"sessionGeneration":state.generation}));
            let _ = reply.send(result);
        }
        Some(EngineCommand::SubmitQueued { text, follow_up, generation, reply }) => {
            if generation != state.generation {
                let _ = reply.send(Err("session changed before queued input admission".into()));
            } else {
                let mode = if follow_up {super::types::StreamingBehavior::FollowUp}else{super::types::StreamingBehavior::Steer};
                super::admission::ordinary(state, text, vec![], Some(mode), reply);
            }
        }
        Some(EngineCommand::EnqueueImages { text, images, follow_up, generation, reply }) => {
            if generation.is_some_and(|generation| generation != state.generation) {
                let _ = reply.send(Err("session changed before queued input admission".into()));
            } else {
                let mode = if follow_up {super::types::StreamingBehavior::FollowUp}else{super::types::StreamingBehavior::Steer};
                super::admission::ordinary(state, text, images, Some(mode), reply);
            }
        }
        Some(EngineCommand::ResumeQueued) => {}
        Some(EngineCommand::Plan{operation,notes,document_id,expected,reply})=>{
            let result=if expected.as_ref().is_some_and(|expected|!expected.matches(&state.observation.borrow())) {
                Err("plan review target changed; refresh the session before acting".into())
            } else {super::plan::command_for(state,&operation,notes,document_id.as_deref())};
            let _=reply.send(result);
        }
        Some(EngineCommand::SetCompaction { enabled, reply }) => {
            let result = super::auto_compaction::set_enabled(state, enabled);
            let _ = reply.send(result);
        }
        Some(EngineCommand::Compact { instructions, reply }) => super::compaction::admit(state, instructions, reply),
        Some(EngineCommand::AbortCompaction { reply }) => {
            if state.compacting { state.abort = true; }
            super::compaction::cancel_pending(state, "Compaction cancelled");
            let _ = reply.send(());
        }
        Some(EngineCommand::AbortRetry { reply }) => {
            if state.retrying { state.abort = true; }
            let _ = reply.send(());
        }
        Some(EngineCommand::SetRetry { enabled, reply }) => {
            state.retry.enabled = enabled;
            let _ = reply.send(state.snapshot());
        }
        Some(EngineCommand::Settings{change,persist,reply}) if state.changing=>state.held_commands.push_back(EngineCommand::Settings{change,persist,reply}),
        Some(EngineCommand::Settings{change,persist,reply})=>{
            let result=super::settings::apply(state,change,persist).map(|mut data|{
                data["sessionGeneration"]=json!(state.generation);data
            });
            let _=reply.send(result);
        }
        Some(EngineCommand::QueueMode { follow_up, all, reply }) => {
            state.queue.set_mode(follow_up, all);
            let _ = reply.send(state.snapshot());
        }
        Some(EngineCommand::Enqueue { text, follow_up, admission_id, reply }) => {
            let mode = if follow_up {super::types::StreamingBehavior::FollowUp}else{super::types::StreamingBehavior::Steer};
            super::admission::ordinary_with_id(state, admission_id, text, vec![], Some(mode), reply);
        }
        Some(EngineCommand::ClearQueue { reply }) => {
            let mut data = super::admission::clear_queue(state).unwrap_or_else(|error| json!({"error":error,"cleared":false}));
            data["sessionGeneration"]=json!(state.generation);
            let _ = reply.send(data);
        }
        Some(EngineCommand::Label {
            entry_id,
            label,
            reply,
        }) => {
            let result = if !state
                .session
                .entries()
                .iter()
                .any(|entry| entry["id"] == entry_id)
            {
                Err("unknown label target".into())
            } else {
                state
                    .session
                    .append("label", json!({"targetId":entry_id,"label":label}))
                    .map(|id| json!({"entryId":id,"sessionGeneration":state.generation}))
                    .map_err(|error| error.to_string())
            };
            let _ = reply.send(result);
        }
        Some(EngineCommand::RewindExact {entry_id,expected,reply,..}) => {
            let target=(|| -> Result<usize,String> {
                if expected.instance_id!=super::identity::runtime().instance_id
                    ||Some(expected.session_id.as_str())!=state.session.header["id"].as_str()
                    ||expected.session_generation!=state.generation {
                    return Err("Selected turn belongs to another runtime or session generation".into());
                }
                let entries=state.session.active_entries();
                let users:Vec<_>=entries.iter().filter(|entry|entry["type"]=="message"&&entry["message"]["role"]=="user").collect();
                let at=users.iter().position(|entry|entry["id"].as_str()==Some(entry_id.as_str()))
                    .ok_or("Selected native turn is no longer on the active branch")?;
                Ok(at+1)
            })();
            match target {
                Ok(turn)=>return control(state,Some(EngineCommand::Rewind {turn:Some(turn),reply})),
                Err(error)=>{let _=reply.send(Err(error));},
            }
        }
        Some(EngineCommand::Rewind { turn, reply }) if state.has_in_flight_work() && !state.shutdown => {
            state.held_commands.push_back(EngineCommand::Rewind { turn, reply });
        }
        Some(EngineCommand::Rewind { turn, reply }) => {
            let result = if state.shutdown {
                Err("wait for active and queued work before rewinding".into())
            } else {
                let sid = state.session.header["id"].as_str().unwrap_or("").to_string();
                let restore = (|| -> Result<_, String> {
                    let entries = state.session.active_entries();
                    let users: Vec<_> = entries.iter().filter(|e| e["type"] == "message" && e["message"]["role"] == "user").collect();
                    let target = turn.unwrap_or(users.len());
                    if target == 0 || target > users.len() { return Err("rewind turn must name an active user turn (1-based)".into()); }
                    let selected: Vec<String> = users[target-1..].iter().map(|e| e["id"].as_str().unwrap_or("").to_owned()).collect();
                    let parent = users[target-1]["parentId"].as_str().map(str::to_owned);
                    let mut current_user = String::new();
                    let mut effects = false;
                    for entry in &entries {
                        if entry["type"] == "message" && entry["message"]["role"] == "user" { current_user = entry["id"].as_str().unwrap_or("").into(); }
                        if !selected.contains(&current_user) { continue; }
                        if let Some(blocks) = entry["message"]["content"].as_array() {
                            let calls: Vec<String> = blocks.iter().filter(|b| b["type"] == "toolCall" && matches!(b["name"].as_str(), Some("write" | "edit")))
                                .map(|b| b["id"].as_str().unwrap_or("").to_owned()).collect();
                            if calls.is_empty() { continue; }
                            effects = true;
                            if !crate::safety::checkpoint::has_coverage(&state.cwd, &sid, &current_user, &calls).map_err(|e|e.to_string())? {
                                return Err("rewind unavailable: selected history has file effects without exact snapshots".into());
                            }
                        }
                    }
                    let restored = if effects {
                        crate::safety::checkpoint::restore(&state.cwd, &sid, &selected).map_err(|e|format!("rewind failed; inspect files before retrying: {e}"))?
                    } else { Vec::new() };
                    state.session.branch(parent.as_deref()).map_err(|e|format!("files restored but history transition failed: {e}"))?;
                    Ok((target, restored))
                })();
                match restore {
                    Ok((target, restored_files)) => {
                        state.generation += 1;
                        state.publish_identity();
                        Ok(json!({
                            "success": true,
                            "turn": target,
                            "restored_files": restored_files,
                            "scope": "tracked native write/edit files; shell effects are not restored",
                            "leaf_id": state.session.leaf_id(),
                            "sessionGeneration": state.generation,
                        }))
                    }
                    Err(e) => Err(e.to_string()),
                }
            };
            let _ = reply.send(result);
        }
        Some(
            command @ (EngineCommand::NewSession { .. }
            | EngineCommand::NewSessionLinked { .. }
            | EngineCommand::Fork { .. }
            | EngineCommand::Navigate { .. }
            | EngineCommand::Switch { .. }
            | EngineCommand::Import { .. }),
        ) => {
            if state.child_bootstrap.is_some() {
                match command {
                    EngineCommand::NewSession { reply, .. } | EngineCommand::NewSessionLinked { reply, .. } | EngineCommand::Fork { reply, .. }
                    | EngineCommand::Navigate { reply, .. } | EngineCommand::Switch { reply, .. }
                    | EngineCommand::Import { reply, .. } => { let _ = reply.send(Err("child session identity is fixed by its bootstrap".into())); }
                    _ => unreachable!("matched session command"),
                }
            } else { super::session_change::stage(state, command); }
        }
        Some(EngineCommand::Export { path, reply }) => {
            let _ = reply.send(crate::session::export::jsonl(&state.session, &path));
        }
        Some(EngineCommand::ExportHtml { path, reply }) => {
            let path = path.unwrap_or_else(|| state.cwd.join(format!("session-{}.html", uuid::Uuid::new_v4())));
            let path = if path.is_absolute() { path } else { state.cwd.join(path) };
            let _ = reply.send(crate::session::html::export(&state.session, &path));
        }
        Some(EngineCommand::Delete { path, reply }) => {
            if !state.storage_jobs.is_empty() {
                state.held_commands.push_back(EngineCommand::Delete { path, reply });
                return;
            }
            let active = state.session.path.clone();
            state.storage_jobs.spawn(async move {
                let result = crate::session::deletion::delete(&active, &path)
                    .await
                    .map_err(|error| error.to_string());
                let _ = reply.send(result);
            });
        }
        Some(EngineCommand::Rename { name, path, reply }) => {
            let result = crate::session::naming::rename(&mut state.session, path.as_deref(), &name)
                .map_err(|error| error.to_string());
            let _ = reply.send(result);
        }
        Some(EngineCommand::GetState { reply }) => {
            let _ = reply.send(state.snapshot());
        }
        Some(EngineCommand::GetBootstrap { reply }) => {
            let _ = reply.send(state.bootstrap());
        }
        Some(EngineCommand::Stop { reason, expected, reply }) => {
            let result = state.request_stop(reason, expected.as_ref());
            let _ = reply.send(result);
        }
        Some(EngineCommand::Inspect { query, reply }) => {
            if matches!(query, super::types::Query::Models | super::types::Query::ModelControl) && state.selectable_models {
                if let Some(inputs) = &state.child_inputs { state.catalog.reload_in(inputs); }
                else if let Some(config) = &state.resources { state.catalog.reload_at(config); }
                else { state.catalog.reload(); }
            }
            let _ = reply.send(state.inspect(query));
        }
        Some(EngineCommand::Abort { reply }) => {
            abort_deferred(state,false);
            super::compaction::cancel_pending(state, "Compaction cancelled");
            if let Some(pending) = state.pending.as_mut() {
                pending.cancelled = true;
            }
            state.abort = true;
            let _ = reply.send(());
        }
        Some(EngineCommand::ExternalPrompt {prompt,mode,reply}) => {
            let result=(|| {
                super::admission::admit(state, uuid::Uuid::new_v4().to_string(),
                    super::admission::Input::External { prompt, mode })?;
                Ok(true)
            })();
            let _=reply.send(result);
        }
        Some(EngineCommand::RpcPrompt { text, images, streaming_behavior, reply }) => {
            super::admission::ordinary(state, text, images, streaming_behavior, reply);
        }
        Some(EngineCommand::SideCompleted {..} | EngineCommand::CacheWarming { .. } | EngineCommand::CacheWarmDue { .. } | EngineCommand::SideReceipt { .. } |
            EngineCommand::PreparedImages { .. } | EngineCommand::DiagnosticReady { .. } | EngineCommand::CommandsClosed) => unreachable!("internal completions handled before control"),
        Some(EngineCommand::Shutdown) | None => {
            if !state.shutdown {
                state.observation.send_modify(|observation| {
                    observation.lifecycle = json!({"phase":"requested","reason":"transport_closed",
                        "operationId":null,"journaled":false,"engineStopped":false,
                        "socketRemoved":false,"processExited":null});
                });
            }
            state.abort = true;
            state.shutdown = true;
        }
    }
}

async fn apply_pending(
    state: &mut AgentState,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
) {
    let pending = state.pending.take().expect("pending replacement");
    if pending.cancelled {
        state.changing = false;
        state.abort = false;
        let _ = pending.reply.send(Err("session change aborted".into()));
        return;
    }
    state.abort = false;
    let (barrier, mut crossed) = tokio::sync::oneshot::channel();
    let result: crate::Result<()> = if emit(state, commands, output, EngineEvent::Barrier(barrier))
        .await
    {
        loop {
            tokio::select! {
                result = &mut crossed => break result.map_err(Into::into),
                command = commands.recv() => {
                    control(state, command);
                    if state.abort || state.shutdown { break Err("session change aborted".into()); }
                }
            }
        }
    } else {
        Err("session change output closed".into())
    };
    let result = result.and_then(|()| {
        let generation = state.generation.checked_add(1).ok_or("session generation exhausted")?;
        let destination = pending.session.as_ref().unwrap_or(&state.session);
        let leaf = pending.branch.as_ref().map_or_else(|| destination.leaf_id(), |branch| branch.destination());
        let (auth_policy, auth_dispatch) = super::defaults::resolve_auth_policy_at(destination, &state.saved_defaults, leaf)?;
        if let Some(branch) = pending.branch { branch.apply(&mut state.session)?; }
        super::tool_resources::retire(state);
        if let Some(session) = pending.session {
            state.side_questions.retire();
            state.subagents.fork_basis = None;
            state.session = session;
            state.session_start = Some(super::session_start::source(&state.session));
            let (plan_mode,plan_document)=super::plan::restore(&state.session);
            state.plan_mode=plan_mode;state.plan_document=plan_document;
            super::defaults::restore_thinking(state);
        }
        state.auth_policy = auth_policy;
        state.auth_dispatch = auth_dispatch;
        state.cwd = pending.cwd;
        state.generation = generation;
        state.publish_identity();
        state.queue.clear();
        state.resume_queued = false;
        state.admissions = super::admission::Ledger::recover(&state.session);
        let shared = ox_ai::prompt_cache::InheritedCacheRoute::from_header(&state.session.header).is_some();
        Ok(json!({"cancelled":false,"sessionGeneration":generation,"sessionId":state.session.header["id"],"sessionFile":state.session.path,"text":pending.draft,"editorText":pending.draft,"cacheShared":shared}))
    });
    state.changing = false;
    state.abort = false;
    let _ = pending.reply.send(result);
}
