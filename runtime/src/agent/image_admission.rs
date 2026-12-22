use super::{state::AgentState, types::EngineCommand};
use serde_json::Value;
use std::{path::PathBuf, sync::{Arc, LazyLock, atomic::{AtomicBool, Ordering}}};
use tokio::{sync::{mpsc, Semaphore}, task::{JoinHandle, JoinSet}};

static CODEC: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(1)));
pub(super) type Finish = Box<dyn FnOnce(&mut AgentState, Result<Vec<Value>, String>) -> Option<EngineCommand> + Send>;

#[derive(Default)]
pub(crate) struct State {
    sender: Option<mpsc::Sender<EngineCommand>>,
    next: u64,
    pending: Option<Pending>,
    workers: JoinSet<()>,
}

struct Pending {
    id: u64,
    snapshot: Snapshot,
    cancel: Arc<AtomicBool>,
    finish: Option<Finish>,
}

#[derive(PartialEq)]
struct Snapshot {
    session: Value,
    path: PathBuf,
    generation: u64,
}

impl Snapshot {
    fn capture(state: &AgentState) -> Self {
        Self { session:state.session.header["id"].clone(), path:state.session.path.clone(),
            generation:state.generation }
    }
}

impl Drop for State {
    fn drop(&mut self) {
        if let Some(pending) = &self.pending { pending.cancel.store(true, Ordering::Release); }
    }
}

struct CancelOnDrop(Arc<AtomicBool>, bool);
impl Drop for CancelOnDrop {
    fn drop(&mut self) { if self.1 { self.0.store(true, Ordering::Release); } }
}

pub(super) fn relay(state: &mut AgentState, mut external: mpsc::Receiver<EngineCommand>)
    -> (mpsc::Receiver<EngineCommand>, JoinHandle<()>) {
    let (sender, receiver) = mpsc::channel(super::r#loop::CAPACITY);
    state.image_preparation.sender = Some(sender.clone());
    state.side_questions.sender = Some(sender.clone());
    state.diagnostics.sender = Some(sender.clone());
    let task = tokio::spawn(async move {
        while let Some(command) = external.recv().await {
            if sender.send(command).await.is_err() { return; }
        }
        let _ = sender.send(EngineCommand::CommandsClosed).await;
    });
    (receiver, task)
}

pub(super) fn busy(state: &AgentState) -> bool { state.image_preparation.pending.is_some() }

fn finish(state: &mut AgentState, callback: Finish, result: Result<Vec<Value>, String>) {
    if let Some(command) = callback(state, result) { state.deferred_commands.push_front(command); }
}

pub(super) fn stage(state: &mut AgentState, text: String, images: Vec<Value>, callback: Finish) {
    if let Err(error) = crate::ai::image::validate_prompt(&text, &images) {
        finish(state, callback, Err(error)); return;
    }
    let model = state.provider_model.clone();
    launch(state, callback, move |cancel| {
        crate::ai::image::normalize_prompt_cancellable(&text, &images, model.as_ref(), cancel)
    });
}

fn launch(state: &mut AgentState, callback: Finish,
    kernel: impl FnOnce(&AtomicBool) -> Result<Vec<Value>, String> + Send + 'static) {
    while state.image_preparation.workers.try_join_next().is_some() {}
    if busy(state) {
        finish(state, callback, Err("image preparation is already in progress".into())); return;
    }
    if state.shutdown || state.changing {
        finish(state, callback, Err("image preparation refused while the session is changing or stopping".into())); return;
    }
    let Some(sender) = state.image_preparation.sender.clone() else {
        finish(state, callback, Err("image preparation owner is unavailable".into())); return;
    };
    let Some(id) = state.image_preparation.next.checked_add(1) else {
        finish(state, callback, Err("image preparation identity exhausted".into())); return;
    };
    state.image_preparation.next = id;
    let cancel = Arc::new(AtomicBool::new(false));
    state.image_preparation.pending = Some(Pending { id, snapshot:Snapshot::capture(state),
        cancel:cancel.clone(), finish:Some(callback) });
    let custody = super::blocking::track();
    state.image_preparation.workers.spawn(async move {
        let result = run_kernel(cancel, custody, kernel).await;
        let _ = sender.send(EngineCommand::PreparedImages { id, result }).await;
    });
}

pub(crate) async fn normalize_owned(text: String, images: Vec<Value>, model: Option<Value>,
    cancel: Arc<AtomicBool>) -> Result<Vec<Value>, String> {
    run_kernel(cancel, super::blocking::track(), move |cancel| {
        crate::ai::image::normalize_prompt_cancellable(&text, &images, model.as_ref(), cancel)
    }).await
}

async fn run_kernel(cancel: Arc<AtomicBool>, custody: Option<super::blocking::Guard>,
    kernel: impl FnOnce(&AtomicBool) -> Result<Vec<Value>, String> + Send + 'static)
    -> Result<Vec<Value>, String> {
    let mut cancel_on_drop = CancelOnDrop(cancel.clone(), true);
    let acquire = CODEC.clone().acquire_owned();
    tokio::pin!(acquire);
    let permit = loop {
        if cancel.load(Ordering::Acquire) { return Err("image preparation cancelled".into()); }
        tokio::select! {
            permit = &mut acquire => break permit.map_err(|_| "image preparation codec unavailable")?,
            _ = tokio::time::sleep(std::time::Duration::from_millis(20)) => {},
        }
    };
    let kernel_cancel = cancel.clone();
    let result = tokio::task::spawn_blocking(move || {
        let (_custody, _permit) = (custody, permit);
        if kernel_cancel.load(Ordering::Acquire) { return Err("image preparation cancelled".into()); }
        kernel(&kernel_cancel)
    }).await.map_err(|_| "image preparation worker failed".to_owned())?;
    cancel_on_drop.1 = false;
    if cancel.load(Ordering::Acquire) { Err("image preparation cancelled".into()) } else { result }
}

pub(super) fn cancel(state: &mut AgentState, reason: &str) {
    let callback = state.image_preparation.pending.as_mut().and_then(|pending| {
        pending.cancel.store(true, Ordering::Release);
        pending.finish.take()
    });
    if let Some(callback) = callback { finish(state, callback, Err(reason.into())); }
}

pub(super) fn complete(state: &mut AgentState, id: u64, result: Result<Vec<Value>, String>) {
    if !state.image_preparation.pending.as_ref().is_some_and(|pending| pending.id == id) { return; }
    let pending = state.image_preparation.pending.take().expect("matching image preparation");
    let result = if pending.cancel.load(Ordering::Acquire) || state.shutdown
        || state.changing || Snapshot::capture(state) != pending.snapshot {
        Err("image preparation cancelled or its session/model changed".into())
    } else { result };
    if let Some(callback) = pending.finish { finish(state, callback, result); }
    while state.image_preparation.workers.try_join_next().is_some() {}
}

pub(super) fn guard(state: &mut AgentState, command: EngineCommand) -> Option<EngineCommand> {
    if !busy(state) { return Some(command); }
    if let EngineCommand::AdmitPrompt { session_id, admission_id, input, reply } = command {
        match super::admission::validate_target(state, &session_id)
            .and_then(|()| super::admission::prior_receipt(state, &admission_id, &input)) {
            Ok(Some(receipt)) => { let _ = reply.send(Ok(receipt)); }
            Ok(None) => state.held_commands.push_back(EngineCommand::AdmitPrompt { session_id, admission_id, input, reply }),
            Err(error) => { let _ = reply.send(Err(error)); }
        }
        return None;
    }
    if let EngineCommand::Drain { expected, policy:super::drain::DrainPolicy::Wait, deadline_ms, reply } = command {
        state.publish_identity();
        if !expected.matches(&state.observation.borrow()) {
            let _ = reply.send(Err("stale runtime or session identity".into()));
        } else {
            state.held_commands.push_back(EngineCommand::Drain { expected, policy: super::drain::DrainPolicy::Wait, deadline_ms, reply });
        }
        return None;
    }
    match &command {
        EngineCommand::PreparedImages { .. } | EngineCommand::DiagnosticReady { .. } | EngineCommand::SideQuestion {..} | EngineCommand::GetState { .. }
        | EngineCommand::GetBootstrap { .. } | EngineCommand::GetCanonicalTarget { .. }
        | EngineCommand::Inspect { .. } | EngineCommand::ListAdmissions { .. }
        | EngineCommand::GetSkills { .. } | EngineCommand::GetTemplates { .. }
        | EngineCommand::GetCommands { .. } | EngineCommand::GetEntries { .. }
        | EngineCommand::GraphPacket { .. } | EngineCommand::DecideExecution { .. } | EngineCommand::HumanInputReply { .. }
        | EngineCommand::Drain { .. } | EngineCommand::Stop { .. } | EngineCommand::AgentControl { .. }
        | EngineCommand::LanguageServer { .. }
        | EngineCommand::Admission { action:super::admission::Action::Read, .. } => {},
        EngineCommand::AbortBash { .. } if !state.direct_bash => {},
        EngineCommand::AbortRetry { .. } if !state.retrying => {},
        EngineCommand::AbortCompaction { .. } if !state.compacting => {},
        EngineCommand::Prompt { .. } | EngineCommand::RpcPrompt { .. }
        | EngineCommand::EnqueueImages { .. } | EngineCommand::Enqueue { .. }
        | EngineCommand::SubmitQueued { .. } | EngineCommand::ExternalPrompt { .. }
        | EngineCommand::ChildDelivery { .. } | EngineCommand::PreparedPrompt { .. } => {
            state.held_commands.push_back(command);
            return None;
        },
        EngineCommand::ResumeQueued => { state.resume_queued = true; return None; },
        _ => cancel(state, "image preparation cancelled by a later state change"),
    }
    Some(command)
}

pub(super) async fn shutdown(state: &mut AgentState) {
    cancel(state, "image preparation cancelled by shutdown");
    state.image_preparation.sender.take();
    while state.image_preparation.workers.join_next().await.is_some() {}
    state.image_preparation.pending.take();
}

