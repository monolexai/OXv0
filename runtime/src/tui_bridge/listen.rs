use crate::{
    agent::identity::Observation,
    agent::types::{EngineCommand, EngineEvent},
    Result,
};
use super::{control::{Controller, Fence}, delivery::{self, Limits}, replay};
use ox_protocol::ui::{History, HostProfile, SessionInfo};
use serde_json::{json, Value};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore};

type Observers = Arc<Mutex<Vec<delivery::Sender>>>;
const MAX_HANDSHAKES: usize = 16;
const MAX_CONNECTIONS: usize = 64;
const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

struct PendingConnection { id: String, controller: Controller }
impl Drop for PendingConnection {
    fn drop(&mut self) { self.controller.pending(&self.id, false); }
}

struct StopWaiter { stream: UnixStream, _permit: OwnedSemaphorePermit }

enum PromptAnswer {
    Legacy(oneshot::Receiver<std::result::Result<bool, String>>),
    Durable(oneshot::Receiver<std::result::Result<Value, String>>),
}
impl PromptAnswer {
    async fn receive(self) -> Option<std::result::Result<(bool, Option<Value>), String>> {
        match self {
            Self::Legacy(answer) => answer.await.ok().map(|answer| answer.map(|queued| (queued, None))),
            Self::Durable(answer) => answer.await.ok().map(|answer| answer.map(|data| (data["state"] == "queued", Some(data)))),
        }
    }
}

struct Unattended {
    settings: PathBuf,
    minute: std::time::Duration,
}

impl Unattended {
    fn minutes(settings: PathBuf) -> Self {
        Self { settings, minute: std::time::Duration::from_secs(60) }
    }

    fn deadline(&self) -> Option<tokio::time::Instant> {
        const DEFAULT_UNATTACHED_TIMEOUT_MINUTES: u64 = 30;
        let minutes = std::fs::read_to_string(&self.settings)
            .ok()
            .and_then(|body| serde_json::from_str::<Value>(&body).ok())
            .and_then(|value| value["unattachedTimeoutMinutes"].as_u64())
            .unwrap_or(DEFAULT_UNATTACHED_TIMEOUT_MINUTES);
        if minutes == 0 {
            return None;
        }
        Some(tokio::time::Instant::now() + self.minute.checked_mul(u32::try_from(minutes).ok()?)?)
    }
}

async fn expiry(at: Option<tokio::time::Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

fn in_flight(state: &Value) -> bool {
    if let Some(work) = state["hasInFlightWork"].as_bool() { return work; }
    [
        "isStreaming",
        "isBashRunning",
        "isCompacting",
        "isRetrying",
        "isChangingSession",
    ]
    .iter()
    .any(|name| state[*name] == true)
}

pub fn detach_from_terminal() {
    unsafe {
        libc::signal(libc::SIGHUP, libc::SIG_IGN);
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        let _ = libc::setsid();
    }
}

pub async fn run_root(
    commands: mpsc::Sender<EngineCommand>,
    events: mpsc::Receiver<EngineEvent>,
    observation: watch::Receiver<Observation>,
) -> Result<()> {
    let initial = observation.borrow().clone();
    let path = socket_path(&root_name(crate::agent::identity::runtime()))?;
    if let Some(dir) = path.parent() {
        sweep_departed(dir);
    }
    let listener = bind(&path)?;
    crate::session::fresh::publish(&path, &commands).await?;
    announce(&path, &initial.session_id, &initial.session_file, &initial.cwd.to_string_lossy())?;
    let unattended = Unattended::minutes(
        crate::resources::Config::from_env(&initial.cwd)
            .map(|config| config.display_settings_path())
            .unwrap_or_default(),
    );
    serve_observed(listener, path, commands, events, observation, unattended).await
}

async fn serve_observed(
    listener: UnixListener,
    path: PathBuf,
    commands: mpsc::Sender<EngineCommand>,
    events: mpsc::Receiver<EngineEvent>,
    mut observation: watch::Receiver<Observation>,
    unattended: Unattended,
) -> Result<()> {
    let socket = SocketOwner::new(path.clone())?;
    let (sink_tx, sink_rx) = watch::channel(None);
    let observers: Observers = Arc::new(Mutex::new(Vec::new()));
    let activity = Arc::new(AtomicU8::new(ACTIVITY_IDLE));
    let mut forwarding = tokio::spawn(forward(events, sink_rx, Arc::clone(&observers), Arc::clone(&activity)));
    let controller = Controller::default();
    controller.set_socket(path.clone());
    let (release_tx, mut release_rx) = mpsc::channel::<Fence>(MAX_CONNECTIONS);
    let delivery_log = delivery::Log::default();
    let connection_slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let handshake_slots = Arc::new(Semaphore::new(MAX_HANDSHAKES));
    let mut connection_tasks = tokio::task::JoinSet::new();
    let (answer_tx, mut answers) = mpsc::channel::<Value>(1);
    let (idle_stop_tx, mut idle_stops) = mpsc::channel::<bool>(1);
    let mut ends_at = unattended.deadline();
    let prompt_slots=Arc::new(tokio::sync::Semaphore::new(16));
    let observer_slots=Arc::new(tokio::sync::Semaphore::new(16));
    let mut prompt_tasks=tokio::task::JoinSet::new();
    let mut handshakes: tokio::task::JoinSet<Option<(UnixStream, Value, OwnedSemaphorePermit,
        crate::agent::identity::Expected, u64, PendingConnection)>> = tokio::task::JoinSet::new();
    let mut stopping = false;
    let mut stop_tasks = tokio::task::JoinSet::new();
    let mut stop_waiters = Vec::new();
    loop {
        while prompt_tasks.try_join_next().is_some() {}
        while connection_tasks.try_join_next().is_some() {}
        tokio::select! {
            biased;
            _ = &mut forwarding => {
                drop(listener);
                finish_stop(&socket, &observation, &mut stop_tasks, &mut stop_waiters).await;
                return Ok(());
            }
            changed = observation.changed() => {
                if changed.is_err() || observation.borrow().lifecycle["engineStopped"] == true {
                    drop(listener);
                    finish_stop(&socket, &observation, &mut stop_tasks, &mut stop_waiters).await;
                    forwarding.abort();
                    return if changed.is_ok() { Ok(()) } else { Err("runtime observation ended without settled receipt".into()) };
                }
                if observation.borrow().lifecycle["phase"] == "drain_timed_out" {
                    stopping = false;
                    ends_at = if controller.occupied() { None } else { unattended.deadline() };
                    expire_drain_waiters(&mut stop_waiters, &mut connection_tasks, observation.borrow().lifecycle.clone());
                }
            }
            Some(result) = stop_tasks.join_next(), if !stop_tasks.is_empty() => {
                if let Ok(Some(stream)) = result { stop_waiters.push(stream); }
                if observation.borrow().lifecycle["phase"] == "drain_timed_out" {
                    stopping = false;
                    expire_drain_waiters(&mut stop_waiters, &mut connection_tasks, observation.borrow().lifecycle.clone());
                }
                if stop_tasks.is_empty() && stop_waiters.is_empty() && observation.borrow().lifecycle["phase"] == "running" {
                    stopping = false;
                }
            }
            Some(accepted) = idle_stops.recv() => {
                if !accepted {
                    stopping = false;
                    ends_at = unattended.deadline();
                }
            }
            Some(fence) = release_rx.recv() => {
                if !controller.release(&fence) { continue; }
                let _ = sink_tx.send(None);
                ends_at = unattended.deadline();
            }
            Some(state) = answers.recv() => {
                if controller.occupied() {
                } else if in_flight(&state) {
                    ends_at = unattended.deadline();
                } else {
                    let (reply, accepted) = oneshot::channel();
                    let expected = Some(observation.borrow().expected());
                    if commands.try_send(EngineCommand::Stop { reason:"idle_expiry", expected, reply }).is_ok() {
                        stopping = true;
                        let idle_stop_tx = idle_stop_tx.clone();
                        tokio::spawn(async move {
                            let accepted = matches!(accepted.await, Ok(Ok(_)));
                            let _ = idle_stop_tx.send(accepted).await;
                        });
                    } else {
                        ends_at = unattended.deadline();
                    }
                }
            }
            _ = expiry(ends_at), if ends_at.is_some() && !stopping => {
                ends_at = None;
                let (reply, answered) = oneshot::channel();
                if commands.try_send(EngineCommand::GetState { reply }).is_ok() {
                    let answer_tx = answer_tx.clone();
                    tokio::spawn(async move {
                        if let Ok(state) = answered.await {
                            let _ = answer_tx.send(state).await;
                        }
                    });
                } else {
                    ends_at = unattended.deadline();
                }
            }
            Some(result)=handshakes.join_next(), if !handshakes.is_empty()=>{
                let Ok(Some((mut stream,value,connection_permit,captured,captured_epoch,pending)))=result else {continue;};
                let occupied=controller.occupied();
                if matches!(value["type"].as_str(),Some("attach"|"observe"|"shutdown"|"drain"))
                    && !captured.matches(&observation.borrow()) {
                    let response = json!({"type":"response","command":value["type"],"success":false,"error":"stale runtime or session identity"});
                    write_reply(&mut stream, &response).await;
                    continue;
                }
                if stopping && !matches!(value["type"].as_str(),Some("probe"|"stop_status"|"shutdown"|"drain"|"attach"|"observe"|"observe_status")) {
                    let response = json!({"type":"response","command":value["type"],"success":false,"error":"runtime stopping"});
                    write_reply(&mut stream, &response).await;
                    continue;
                }
                match value["type"].as_str() {
                    Some("delegated_models") => {
                        let lease = controller.delegated(&value);
                        match lease {
                            Ok(grant) => {
                                let commands = commands.clone();
                                connection_tasks.spawn(async move {
                                    let _permit = connection_permit;
                                    super::delegated_models::serve(stream, value, grant, commands).await;
                                });
                            },
                            Err(_) => write_reply(&mut stream, &json!({"type":"response","success":false,"error":"delegation_unavailable"})).await,
                        }
                    }
                    Some("send_prompt") => {
                        use ox_protocol::prompt::{PromptAccessRequest,PromptReceipt,PromptStatus};
                        while prompt_tasks.try_join_next().is_some() {}
                        let admission = value.get("admissionId").cloned();
                        let mut prompt_request = value.clone();
                        if let Some(object) = prompt_request.as_object_mut() { object.remove("admissionId"); }
                        let Ok(PromptAccessRequest::SendPrompt {prompt,mode})=serde_json::from_value(prompt_request) else {continue;};
                        let admission_id = admission.as_ref().and_then(Value::as_str).map(str::to_owned);
                        let invalid=prompt.validate(&observation.borrow().session_id).is_err()
                            || admission.as_ref().is_some_and(|_| admission_id.as_deref()
                                .is_none_or(|id| crate::agent::admission::validate_id(id).is_err()));
                        if invalid {
                            let receipt=PromptReceipt::for_prompt(&prompt,PromptStatus::Rejected,Some("invalid_prompt"));
                            let mut bytes=serde_json::to_vec(&receipt)?;bytes.push(b'\n');
                            let _=tokio::time::timeout(std::time::Duration::from_secs(5),stream.write_all(&bytes)).await;
                            continue;
                        }
                        let (request, accepted) = if let Some(admission_id) = admission_id {
                            let (reply, accepted) = oneshot::channel();
                            (EngineCommand::AdmitPrompt { admission_id, session_id:prompt.origin.session_id.clone(),
                                input:crate::agent::admission::Input::External { prompt:prompt.clone(), mode }, reply }, PromptAnswer::Durable(accepted))
                        } else {
                            let (reply, accepted) = oneshot::channel();
                            (EngineCommand::ExternalPrompt { prompt:prompt.clone(), mode, reply }, PromptAnswer::Legacy(accepted))
                        };
                        let slots=prompt_slots.clone();
                        let commands=commands.clone();
                        prompt_tasks.spawn(async move {
                            let _permit=slots.acquire_owned().await;
                            let _connection=connection_permit;
                            let (receipt, admission)=if commands.send(request).await.is_err() {
                                (PromptReceipt::for_prompt(&prompt,PromptStatus::Rejected,Some("runtime stopping")),None)
                            }else{match tokio::time::timeout(std::time::Duration::from_secs(30),accepted.receive()).await {
                                Ok(Some(Ok((queued,admission))))=>(PromptReceipt::for_prompt(&prompt,if queued {PromptStatus::Queued}else{PromptStatus::Accepted},None),admission),
                                Ok(Some(Err(_)))=>(PromptReceipt::for_prompt(&prompt,PromptStatus::Rejected,Some("engine_refused")),None),
                                _=>(PromptReceipt::for_prompt(&prompt,PromptStatus::Unknown,Some("acceptance_unknown")),None),
                            }};
                            let mut receipt = serde_json::to_value(receipt).unwrap_or(Value::Null);
                            if let Some(admission) = admission { receipt["admission"] = admission; }
                            if let Ok(mut bytes)=serde_json::to_vec(&receipt) {
                                bytes.push(b'\n');
                                let _=tokio::time::timeout(std::time::Duration::from_secs(5),stream.write_all(&bytes)).await;
                            }
                        });
                    }
                    Some("abort" | "set_model" | "set_thinking_level" | "extension_ui_response") => {
                        let commands = commands.clone();
                        connection_tasks.spawn(async move {
                            let _permit = connection_permit;
                            let kind = value["type"].as_str().unwrap_or("").to_owned();
                            let id = value["id"].clone();
                            let (admitted, _) = oneshot::channel();
                            let response = match tokio::time::timeout(
                                std::time::Duration::from_secs(10),
                                super::commands::dispatch(value, commands, admitted),
                            )
                            .await
                            {
                                Ok(response) => response,
                                Err(_) => json!({"type":"response","id":id,"command":kind,"success":false,"error":"control_timeout"}),
                            };
                            write_reply(&mut stream, &response).await;
                        });
                    }
                    Some("probe") => {}
                    Some("auth_context") => {
                        let response = auth_context_response(&value);
                        write_reply(&mut stream, &response).await;
                    }
                    Some("stop_status") => {
                        let response = json!({"type":"response","id":value["id"],"command":"stop_status","success":true,
                            "runtimeIdentity":crate::agent::identity::runtime(),
                            "data":observation.borrow().lifecycle});
                        write_reply(&mut stream, &response).await;
                    }
                    Some("observe_status") => {
                        let response = json!({"type":"response","id":value["id"],"command":"observe_status","success":true,
                            "data":observation_status(&observers, &sink_tx.borrow(), &delivery_log, &controller,
                                MAX_CONNECTIONS-connection_slots.available_permits(), handshakes.len())});
                        write_reply(&mut stream, &response).await;
                    }
                    Some("observe") => {
                        let (observer_slots, observers, delivery_log) = (observer_slots.clone(), Arc::clone(&observers), delivery_log.clone());
                        let (commands, observation, id, subscribe) = (commands.clone(), observation.clone(), pending.id.clone(), value["subscribe"] == true);
                        connection_tasks.spawn(async move {
                            let Ok(observer_permit) = observer_slots.acquire_owned().await else { return; };
                            let (wire, packets) = delivery::channel(id, "observer", Limits::observer(), delivery_log.clone());
                            {
                                let mut live = observers.lock().unwrap_or_else(|error| error.into_inner());
                                live.retain(|observer| !observer.is_closed());
                                live.push(wire.clone());
                            }
                            observe(stream, packets, wire, commands, observer_permit, connection_permit, captured,
                                observation, subscribe, delivery_log).await;
                        });
                    }
                    Some("shutdown" | "drain") => {
                        let (reply, accepted) = oneshot::channel();
                        let kind = value["type"].as_str().unwrap().to_owned();
                        let command = if kind == "drain" {
                            let target = serde_json::from_value::<crate::agent::identity::Expected>(value["target"].clone());
                            let policy = serde_json::from_value::<crate::agent::drain::DrainPolicy>(value["policy"].clone());
                            let (Ok(expected), Ok(policy), Some(deadline_ms)) = (target, policy, value["deadlineMs"].as_u64()) else {
                                write_reply(&mut stream, &json!({"type":"response","id":value["id"],"command":kind,"success":false,"error":"exact target, policy and deadlineMs required"})).await;
                                continue;
                            };
                            if !expected.matches(&observation.borrow()) {
                                write_reply(&mut stream, &json!({"type":"response","id":value["id"],"command":kind,"success":false,"error":"stale runtime or session identity"})).await;
                                continue;
                            }
                            EngineCommand::Drain { expected, policy, deadline_ms, reply }
                        } else { EngineCommand::Stop { reason:"explicit_shutdown", expected:Some(captured), reply } };
                        stopping = true;
                        let id = value["id"].clone();
                        let commands = commands.clone();
                        stop_tasks.spawn(async move {
                            if commands.send(command).await.is_err() {
                                let response = json!({"type":"response","command":kind,"success":false,"error":"engine unavailable"});
                                write_reply(&mut stream, &response).await;
                                return None;
                            }
                            let result = tokio::time::timeout(std::time::Duration::from_secs(2), accepted).await;
                            let (success, data, error) = match result {
                                Ok(Ok(Ok(receipt))) => (true, receipt, Value::Null),
                                Ok(Ok(Err(error))) => (false, Value::Null, json!(error)),
                                _ => (false, json!({"phase":"unknown","engineStopped":null,"processExited":null}), json!("stop admission unknown")),
                            };
                            let response = json!({"type":"response","id":id,"command":kind,"success":success,"data":data,"error":error});
                            let bytes = super::wire::encode(&response).ok()?;
                            tokio::time::timeout(std::time::Duration::from_secs(2), stream.write_all(&bytes)).await.ok()?.ok()?;
                            success.then_some(StopWaiter { stream, _permit:connection_permit })
                        });
                    }
                    Some("attach") => {
                        if occupied && value.get("handoff").is_none() {
                            let id = observation.borrow().session_id.clone();
                            let _ = tokio::time::timeout(delivery::WRITE_TIMEOUT, stream.write_all(&busy_line(&id)?)).await;
                            continue;
                        }
                        let handoff = match value.get("handoff") {
                            None => None,
                            Some(value) => match serde_json::from_value::<Fence>(value.clone()) {
                                Ok(fence) => Some(fence),
                                Err(_) => {
                                    write_reply(&mut stream, &json!({"type":"response","command":"attach","success":false,"error":"invalid_handoff_fence"})).await;
                                    continue;
                                }
                            }
                        };
                        let (wire, packets) = delivery::channel(pending.id.clone(), "controller", Limits::controller(), delivery_log.clone());
                        let lease = match controller.claim(pending.id.clone(), captured_epoch, handoff.as_ref(), wire.clone()) {
                            Ok(lease) => lease,
                            Err(error) => {
                                write_reply(&mut stream, &json!({"type":"response","command":"attach","success":false,"error":error.to_string()})).await;
                                continue;
                            }
                        };
                        lease.bind_peer(&stream);
                        if value["controller"] == true || handoff.is_some() {
                            wire.send(super::wire::encode(&json!({"type":"response","command":"attach","success":true,
                                "data":{"lease":lease.fence,"target":captured}}))?)?;
                        }
                        ends_at = None;
                        sink_tx.send(Some(wire.clone()))?;
                        let (reader, writer) = stream.into_split();
                        let commands = commands.clone();
                        let release_tx = release_tx.clone();
                        connection_tasks.spawn(async move {
                            let _connection = connection_permit;
                            let fence = lease.fence.clone();
                            let _ = super::framing::socket_pump(
                                reader, writer, commands, wire, packets, lease,
                            )
                            .await;
                            let _ = release_tx.send(fence).await;
                        });
                    }
                    _ => {}
                }
            }
            accepted = listener.accept() => {
                let (mut stream, _) = accepted?;
                let captured = observation.borrow().clone();
                let captured_epoch = controller.epoch();
                let id = uuid::Uuid::new_v4().to_string();
                let mut hello: Value = serde_json::from_slice(&hello_line(&captured, controller.occupied())?)?;
                hello["connectionId"] = json!(id);
                hello["controller"] = controller.snapshot();
                hello["activity"] = json!(activity_word(activity.load(Ordering::Acquire)));
                let hello = super::wire::encode(&hello)?;
                controller.pending(&id, true);
                let pending = PendingConnection { id, controller:controller.clone() };
                let (connection_slots, handshake_slots) = (connection_slots.clone(), handshake_slots.clone());
                handshakes.spawn(async move {
                    let connection_permit = connection_slots.acquire_owned().await.ok()?;
                    let _handshake = handshake_slots.acquire_owned().await;
                    let result = tokio::time::timeout(HANDSHAKE_TIMEOUT, async {
                        stream.write_all(&hello).await.map_err(|_| "handshake_write_failed")?;
                        let first = read_line(&mut stream).await.map_err(|error| match error.to_string().as_str() {
                            "client closed before handshake" => "handshake_eof",
                            _ => "handshake_read_failed",
                        })?;
                        serde_json::from_slice::<Value>(first.trim_ascii()).map_err(|_| "handshake_invalid_json")
                    }).await;
                    match result {
                        Ok(Ok(value)) => Some((stream, value, connection_permit, captured.expected(), captured_epoch, pending)),
                        failure => {
                            let reason = match failure { Err(_) => "handshake_timeout", Ok(Err(reason)) => reason, _ => unreachable!() };
                            if let Ok(bytes) = super::wire::encode(&json!({"type":"response","success":false,"error":reason})) {
                                let _ = stream.try_write(&bytes);
                            }
                            None
                        }
                    }
                });
                tokio::task::yield_now().await;
            }
        }
    }
}

struct SocketOwner {
    path: PathBuf,
    device: u64,
    inode: u64,
    removed: AtomicBool,
}
impl SocketOwner {
    fn new(path: PathBuf) -> Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let metadata = std::fs::symlink_metadata(&path)?;
        Ok(Self { path, device: metadata.dev(), inode: metadata.ino(), removed: AtomicBool::new(false) })
    }
    fn remove(&self) -> bool {
        use std::os::unix::fs::MetadataExt;
        if self.removed.load(Ordering::SeqCst) { return true; }
        let removed = match std::fs::symlink_metadata(&self.path) {
            Ok(metadata) if metadata.dev() == self.device && metadata.ino() == self.inode => std::fs::remove_file(&self.path).is_ok(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => true,
            _ => false,
        };
        if removed { self.removed.store(true, Ordering::SeqCst); }
        removed
    }
}
impl Drop for SocketOwner {
    fn drop(&mut self) { self.remove(); }
}

async fn finish_stop(
    socket: &SocketOwner,
    observation: &watch::Receiver<Observation>,
    pending: &mut tokio::task::JoinSet<Option<StopWaiter>>,
    waiters: &mut Vec<StopWaiter>,
) {
    let mut receipt = observation.borrow().lifecycle.clone();
    if receipt["engineStopped"] != true {
        receipt["phase"] = json!("unknown");
        receipt["engineStopped"] = Value::Null;
        receipt["journaled"] = Value::Null;
        receipt["observationError"] = json!("engine ended without a settled receipt");
    }
    receipt["socketRemoved"] = json!(socket.remove());
    receipt["processExited"] = Value::Null;
    receipt["runtimeIdentity"] = json!(crate::agent::identity::runtime());
    let _ = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while let Some(result) = pending.join_next().await {
            if let Ok(Some(stream)) = result { waiters.push(stream); }
        }
    }).await;
    let settled = receipt["engineStopped"] == true;
    let Ok(bytes) = super::wire::encode(&json!({"type":"response","command":"shutdown_settled",
        "success":settled,"error":if settled { Value::Null } else { json!("engine settlement unknown") },"data":receipt})) else { return; };
    let mut writing = tokio::task::JoinSet::new();
    for mut waiter in waiters.drain(..) {
        let bytes = bytes.clone();
        writing.spawn(async move {
            let _permit = waiter._permit;
            let _ = tokio::time::timeout(std::time::Duration::from_secs(2), waiter.stream.write_all(&bytes)).await;
        });
    }
    while writing.join_next().await.is_some() {}
}

fn expire_drain_waiters(waiters: &mut Vec<StopWaiter>, tasks: &mut tokio::task::JoinSet<()>, receipt: Value) {
    for mut waiter in waiters.drain(..) {
        let receipt = receipt.clone();
        tasks.spawn(async move {
            let _permit = waiter._permit;
            write_reply(&mut waiter.stream, &json!({"type":"response","command":"shutdown_settled","success":false,
                "error":"drain_timed_out","data":receipt})).await;
        });
    }
}

fn socket_path(name: &str) -> Result<PathBuf> {
    let home = ox_protocol::paths::home_directory().ok_or("HOME or USERPROFILE required")?;
    Ok(ox_protocol::paths::configured_runtime_socket(&home, name)?)
}

fn root_name(identity: &crate::agent::identity::RuntimeIdentity) -> String {
    format!("{}-{}", identity.pid, &identity.instance_id[..8])
}

fn sweep_departed(dir: &Path) {
    use std::os::unix::fs::FileTypeExt;
    let Ok(entries) = std::fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        if !entry.file_type().is_ok_and(|kind| kind.is_socket()) {
            continue;
        }
        let path = entry.path();
        let Some(stem) = path.file_name().and_then(|name| name.to_str()).and_then(|name| name.strip_suffix(".sock")) else {
            continue;
        };
        let Some((pid, instance)) = stem.split_once('-') else { continue };
        if instance.len() != 8 || !instance.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            continue;
        }
        let Ok(pid) = pid.parse::<i32>() else { continue };
        if pid > 0 && departed(pid) {
            let _ = std::fs::remove_file(&path);
        }
    }
}

fn departed(pid: i32) -> bool {
    let alive = unsafe { libc::kill(pid, 0) } == 0;
    !alive && std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
}

fn bind(path: &Path) -> Result<UnixListener> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }
    if path.exists() {
        if std::os::unix::net::UnixStream::connect(path).is_err() {
            let _ = std::fs::remove_file(path);
        } else {
            return Err("runtime socket already bound".into());
        }
    }
    let listener=UnixListener::bind(path)?;
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(path,std::fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

fn announce(path: &Path, session_id: &str, session_file: &Path, cwd: &str) -> Result<()> {
    let mut out = std::io::stdout();
    writeln!(
        out,
        "{}",
        json!({
            "type":"listening",
            "socket": path.to_string_lossy(),
            "sessionId": session_id,
            "sessionFile": session_file.to_string_lossy(),
            "cwd": cwd,
            "runtimeIdentity":crate::agent::identity::runtime(),
        })
    )?;
    out.flush()?;
    Ok(())
}

fn auth_context_response(request: &Value) -> Value {
    let result = (|| -> Result<Value> {
        Ok(serde_json::to_value(ox_auth::auth_store_context()?)?)
    })();
    match result {
        Ok(data) => json!({"type":"response","command":"auth_context","id":request["id"],"success":true,"data":data}),
        Err(_) => json!({"type":"response","command":"auth_context","id":request["id"],"success":false,"error":"authentication context unavailable"}),
    }
}

fn hello_line(observation: &Observation, attached: bool) -> Result<Vec<u8>> {
    let mut profile = HostProfile::full(
        super::identity(),
        SessionInfo {
            id: observation.session_id.clone(),
            cwd: observation.cwd.to_string_lossy().into_owned(),
            attached,
        },
        History::JournalFile {
            path: observation.session_file.to_string_lossy().into_owned(),
        },
    );
    profile.capabilities.insert(ox_protocol::ui::Capability::BootstrapSnapshot);
    profile.capabilities.extend(super::runtime_capabilities());
    let mut hello = profile.to_hello()?;
    hello["runtimeIdentity"] = json!(observation.runtime_identity);
    hello["sessionGeneration"] = json!(observation.session_generation);
    hello["lifecycle"] = observation.lifecycle.clone();
    hello["rootControl"] = crate::control::capabilities();
    hello["rootControl"]["mode"] = json!("socket");
    hello["rootControl"]["observerSubscriptions"] = json!(1);
    hello["rootControl"]["controllerHandoff"] = json!(1);
    hello["rootControl"]["modelDelegation"] = json!(1);
    if let Some(capabilities)=hello["capabilities"].as_array_mut(){capabilities.push(json!("native_model_delegation_v1"));}
    hello["rootControl"]["limits"] = json!({"observers":16,"handshakes":MAX_HANDSHAKES,"connections":MAX_CONNECTIONS,
        "observer":Limits::observer().json(),"controller":Limits::controller().json(),
        "catchupItems":replay::PAGE_ITEMS,"catchupBytes":replay::PAGE_BYTES});
    let mut line = serde_json::to_vec(&hello)?;
    line.push(b'\n');
    Ok(line)
}

fn busy_line(session_id: &str) -> Result<Vec<u8>> {
    let mut line = serde_json::to_vec(&json!({
        "type":"busy",
        "sessionId": session_id,
    }))?;
    line.push(b'\n');
    Ok(line)
}

async fn read_line(stream: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
    let mut line = Vec::new();
    let mut buf = [0u8; 1];
    loop {
        let count = stream.read(&mut buf).await?;
        if count == 0 {
            return Err("client closed before handshake".into());
        }
        line.push(buf[0]);
        if buf[0] == b'\n' {
            return Ok(line);
        }
    }
}

async fn write_reply(stream: &mut UnixStream, value: &Value) {
    if let Ok(bytes) = super::wire::encode(value) {
        let _ = tokio::time::timeout(delivery::WRITE_TIMEOUT, stream.write_all(&bytes)).await;
    }
}

fn observation_status(
    observers: &Observers, sink: &Option<delivery::Sender>, log: &delivery::Log,
    controller: &Controller, connections: usize, handshakes: usize,
) -> Value {
    let observers = observers.lock().unwrap_or_else(|error| error.into_inner()).iter()
        .filter(|observer| !observer.is_closed()).map(delivery::Sender::snapshot).collect::<Vec<_>>();
    json!({"controller":controller.snapshot(),"controllerDelivery":sink.as_ref().map(delivery::Sender::snapshot),
        "observers":observers,"recentDisconnects":log.snapshot(),"connections":connections,"handshakes":handshakes,
        "connectionLimit":MAX_CONNECTIONS,"handshakeLimit":MAX_HANDSHAKES})
}

async fn observe(
    mut stream: UnixStream,
    packets: mpsc::UnboundedReceiver<delivery::Packet>,
    wire: delivery::Sender,
    commands: mpsc::Sender<EngineCommand>,
    _permit: OwnedSemaphorePermit,
    _connection: OwnedSemaphorePermit,
    expected: crate::agent::identity::Expected,
    mut observation: watch::Receiver<Observation>,
    subscribe: bool,
    log: delivery::Log,
) {
    let after = if subscribe {
        match replay::capture(&commands, expected.clone()).await {
            Ok(target) if expected.matches(&observation.borrow()) => {
                write_reply(&mut stream, &json!({"type":"subscription_opened","connectionId":wire.id(),"readOnly":true,
                    "target":target.expected,"frontier":target.frontier,"firstLiveSequence":target.frontier.sequence+1,
                    "recovery":"get_canonical_range_or_local_journal","limits":wire.limits().json()})).await;
                Some(target.frontier)
            }
            result => {
                let error = result.err().unwrap_or_else(|| "stale runtime or session identity".into());
                write_reply(&mut stream, &json!({"type":"response","command":"observe","success":false,"error":error})).await;
                wire.close("subscription_open_failed", None); return;
            }
        }
    } else { None };
    let (mut reader, writer) = stream.into_split();
    let writing = delivery::write(writer, packets, wire.clone(), after);
    let query_observation = observation.clone();
    let reading = async {
        loop {
            let line = read_line(&mut reader).await?;
            let Ok(value) = serde_json::from_slice::<Value>(line.trim_ascii()) else { continue };
            let response = if value["type"] == "get_observation_status" {
                json!({"type":"response","id":value["id"],"command":"get_observation_status","success":true,
                    "data":{"delivery":wire.snapshot(),"recentDisconnects":log.snapshot()}})
            } else if value["type"] == "get_canonical_range" {
                canonical_query(&value, &commands, &expected, &query_observation).await
            } else { observer_query(value, commands.clone()).await };
            wire.send(super::wire::encode(&response)?)?;
        }
        #[allow(unreachable_code)]
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    };
    tokio::pin!(reading, writing);
    loop {
        tokio::select! {
            _ = &mut writing => return,
            _ = &mut reading => { wire.close("observer_input_closed", None); return; }
            changed = observation.changed(), if subscribe => {
                if changed.is_err() || !expected.matches(&observation.borrow()) {
                    wire.close("session_identity_changed", None); return;
                }
            }
        }
    }
}

async fn canonical_query(value: &Value, commands: &mpsc::Sender<EngineCommand>, expected: &crate::agent::identity::Expected,
    observation: &watch::Receiver<Observation>) -> Value {
    let result = async {
        if !expected.matches(&observation.borrow()) { return Err("stale runtime or session identity".to_owned()); }
        let after = value.get("after").filter(|value| !value.is_null()).map(|value| serde_json::from_value(value.clone()))
            .transpose().map_err(|_| "invalid_after_cursor".to_owned())?;
        let through = value.get("through").filter(|value| !value.is_null()).map(|value| serde_json::from_value(value.clone()))
            .transpose().map_err(|_| "invalid_through_cursor".to_owned())?;
        let limit = match value.get("limit") { None => replay::PAGE_ITEMS,
            Some(value) => value.as_u64().and_then(|value| usize::try_from(value).ok()).ok_or("invalid_catchup_limit")? };
        let target = replay::capture(commands, expected.clone()).await?;
        let page = replay::read(target, after, through, limit).await?;
        if !expected.matches(&observation.borrow()) { return Err("stale runtime or session identity".into()); }
        Ok(page)
    }.await;
    match result {
        Ok(data) => json!({"type":"response","id":value["id"],"command":"get_canonical_range","success":true,"data":data}),
        Err(error) => json!({"type":"response","id":value["id"],"command":"get_canonical_range","success":false,"error":error,"resyncRequired":true}),
    }
}

async fn observer_query(mut value: Value, commands: mpsc::Sender<EngineCommand>) -> Value {
    let kind = value["type"].as_str().unwrap_or("").to_owned();
    if kind == "get_available_models" && value.get("refresh").is_some() {
        return json!({"type":"response","id":value["id"],"command":kind,"success":false,"error":"observer"});
    }
    let management = kind == "agent" && value["request"]["op"] == "management_observe";
    if !management && !matches!(kind.as_str(), "get_state" | "get_available_models" | "get_session_stats" | "get_last_assistant_text" | "get_admission" | "list_admissions") {
        return json!({"type":"response","id":value["id"],"command":kind,"success":false,"error":"observer"});
    }
    if management { value["request"]["_observer"] = json!(true); }
    let (admitted, _) = oneshot::channel();
    match tokio::time::timeout(std::time::Duration::from_secs(2), super::commands::dispatch(value.clone(), commands, admitted)).await {
        Ok(response) => response,
        Err(_) => json!({"type":"response","id":value["id"],"command":kind,"success":false,"error":"observation_timeout"}),
    }
}

const ACTIVITY_IDLE: u8 = 0;
const ACTIVITY_WORKING: u8 = 1;
const ACTIVITY_BLOCKED: u8 = 2;
const ACTIVITY_ENDED: u8 = 3;
const ACTIVITY_INTERRUPTED: u8 = 4;

fn activity_word(code: u8) -> &'static str {
    match code {
        ACTIVITY_WORKING => "working",
        ACTIVITY_BLOCKED => "blocked",
        ACTIVITY_ENDED => "ended",
        ACTIVITY_INTERRUPTED => "interrupted",
        _ => "idle",
    }
}

fn is_interrupted_error(error: Option<&str>) -> bool {
    error.is_some_and(|text| {
        let lower = text.to_ascii_lowercase();
        lower.contains("abort") || lower.contains("cancel") || lower.contains("interrupt")
    })
}

fn observe_activity(activity: &AtomicU8, event: &EngineEvent) {
    match event {
        EngineEvent::Canonical(bytes) => {
            for line in bytes.split(|byte| *byte == b'\n') {
                if line.is_empty() {
                    continue;
                }
                let Ok(value) = serde_json::from_slice::<Value>(line) else {
                    continue;
                };
                let kind = value["type"].as_str().unwrap_or_default();
                let lifecycle = value["canonical"]["name"]
                    .as_str()
                    .or_else(|| value["name"].as_str())
                    .unwrap_or_default();
                if kind == "execution_approval_requested" || lifecycle == "execution_approval_requested" {
                    activity.store(ACTIVITY_BLOCKED, Ordering::Release);
                } else if kind == "execution_approval_resolved" || lifecycle == "execution_approval_resolved" {
                    activity.store(ACTIVITY_WORKING, Ordering::Release);
                } else if matches!(
                    kind,
                    "agent_start"
                        | "turn_start"
                        | "message_start"
                        | "message_update"
                        | "tool_execution_start"
                        | "tool_execution_update"
                        | "compaction_start"
                        | "auto_retry_start"
                ) {
                    activity.store(ACTIVITY_WORKING, Ordering::Release);
                } else if kind == "compaction_end" || lifecycle == "compaction_end" {
                    let payload = value
                        .get("canonical")
                        .and_then(|item| item.get("payload"))
                        .or_else(|| value.get("payload"))
                        .unwrap_or(&value);
                    if payload["willRetry"] != true && payload["willContinue"] != true {
                        let aborted = payload["aborted"] == true;
                        let error = payload["errorMessage"].as_str().or_else(|| payload["error"].as_str());
                        let next = if aborted || is_interrupted_error(error) {
                            ACTIVITY_INTERRUPTED
                        } else {
                            ACTIVITY_ENDED
                        };
                        activity.store(next, Ordering::Release);
                    }
                } else if kind == "agent_settled" || lifecycle == "agent_settled" {
                    let error = value["error"]
                        .as_str()
                        .or_else(|| value["canonical"]["payload"]["error"].as_str())
                        .or_else(|| value["payload"]["error"].as_str());
                    let next = if is_interrupted_error(error) {
                        ACTIVITY_INTERRUPTED
                    } else {
                        ACTIVITY_ENDED
                    };
                    activity.store(next, Ordering::Release);
                }
            }
        }
        EngineEvent::Start
        | EngineEvent::MessageStart
        | EngineEvent::Token(_)
        | EngineEvent::Thinking(_)
        | EngineEvent::ToolStart { .. }
        | EngineEvent::ToolDelta { .. }
        | EngineEvent::CompactionStart { .. }
        | EngineEvent::RetryStart { .. }
        | EngineEvent::BashDelta { .. } => {
            activity.store(ACTIVITY_WORKING, Ordering::Release);
        }
        EngineEvent::BashEnd { cancelled } => {
            let next = if *cancelled {
                ACTIVITY_INTERRUPTED
            } else {
                ACTIVITY_ENDED
            };
            activity.store(next, Ordering::Release);
        }
        EngineEvent::CompactionEnd { aborted, will_retry, will_continue, error, .. } => {
            if !*will_retry && !*will_continue {
                let next = if *aborted || is_interrupted_error(error.as_deref()) {
                    ACTIVITY_INTERRUPTED
                } else {
                    ACTIVITY_ENDED
                };
                activity.store(next, Ordering::Release);
            }
        }
        EngineEvent::End { error, .. } => {
            let next = if is_interrupted_error(error.as_deref()) {
                ACTIVITY_INTERRUPTED
            } else {
                ACTIVITY_ENDED
            };
            activity.store(next, Ordering::Release);
        }
        _ => {}
    }
}

async fn forward(
    mut events: mpsc::Receiver<EngineEvent>,
    mut sink: watch::Receiver<Option<delivery::Sender>>,
    observers: Observers,
    activity: Arc<AtomicU8>,
) {
    let mut canonical = false;
    let mut next = None;
    loop {
        let event = match next.take() {
            Some(event) => event,
            None => tokio::select! {
                changed = sink.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    continue;
                }
                event = events.recv() => {
                    let Some(event) = event else { return; };
                    event
                }
            },
        };
        if let EngineEvent::Barrier(crossed) = event {
            let _ = crossed.send(());
            continue;
        }
        let event = match event {
            EngineEvent::Canonical(bytes) => EngineEvent::Canonical(batch(bytes, &mut events, &mut next)),
            event => event,
        };
        observe_activity(&activity, &event);
        let wire = sink.borrow().clone();
        if let Err(error) = send_event(wire.as_ref(), &observers, event, &mut canonical).await {
            eprintln!("{error}");
        }
    }
}

fn batch(mut bytes: Vec<u8>, events: &mut mpsc::Receiver<EngineEvent>, next: &mut Option<EngineEvent>) -> Vec<u8> {
    let limit = delivery::Limits::observer().packet;
    while bytes.len() < limit {
        match events.try_recv() {
            Ok(EngineEvent::Canonical(more)) if bytes.len() + more.len() <= limit => bytes.extend_from_slice(&more),
            Ok(event) => { *next = Some(event); break; }
            Err(_) => break,
        }
    }
    bytes
}

async fn send_event(
    wire: Option<&delivery::Sender>,
    observers: &Observers,
    event: EngineEvent,
    canonical: &mut bool,
) -> Result<()> {
    if matches!(event, EngineEvent::CanonicalReplayEnd) {
        return relay(wire, observers, b"{\"type\":\"canonical_replay_end\"}\n".to_vec()).await;
    }
    if let EngineEvent::Canonical(bytes) = event {
        *canonical = true;
        return relay(wire, observers, bytes).await;
    }
    if *canonical {
        return Ok(());
    }
    for packet in super::delta::packets(event) {
        relay(wire, observers, super::wire::encode(&packet)?).await?;
    }
    Ok(())
}

async fn relay(
    wire: Option<&delivery::Sender>,
    observers: &Observers,
    packet: Vec<u8>,
) -> Result<()> {
    let packet: Arc<[u8]> = Arc::from(packet);
    {
        let mut live = observers.lock().unwrap_or_else(|error| error.into_inner());
        live.retain(|observer| observer.send_shared(packet.clone()).is_ok());
    }
    if let Some(wire) = wire {
        let _ = wire.send_shared(packet);
    }
    Ok(())
}

