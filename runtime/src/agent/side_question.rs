use super::{
    state::AgentState,
    types::{EngineCommand, EngineEvent},
};
use crate::ai::{
    client::{Client, Request, StreamTask},
    stream::StreamEvent,
};
use ox_ai::prompt_cache::{InheritedCacheRoute, Warming};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

type Reply = oneshot::Sender<Result<Value, String>>;

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct Basis {
    provider: String,
    model: String,
    system: Vec<Value>,
    tools: Vec<Value>,
    thinking: Option<String>,
    plan_mode: bool,
}

impl Basis {
    pub(super) fn capture(state: &AgentState, request: &Request, leading: usize) -> Self {
        Self {
            provider: state
                .provider_model
                .as_ref()
                .and_then(|m| m["provider"].as_str())
                .unwrap_or_default()
                .into(),
            model: state
                .provider_model
                .as_ref()
                .and_then(|m| m["id"].as_str())
                .unwrap_or_default()
                .into(),
            system: request.messages[..leading].to_vec(),
            tools: request.tools.clone(),
            thinking: request.thinking.clone(),
            plan_mode: state.plan_mode,
        }
    }

    pub(super) fn restore(&self, state: &AgentState, request: &mut Request, leading: &mut usize) {
        if state
            .provider_model
            .as_ref()
            .is_some_and(|m| m["id"] == self.model && m["provider"] == self.provider)
            && self.plan_mode == state.plan_mode
            && self.tools == request.tools
            && (self.thinking == request.thinking || (state.child_bootstrap.is_none()
                && state.provider_model.as_ref().is_some_and(|m| m["supportsReasoningEffortUpdates"] == true)))
            && (state.child_bootstrap.is_none() || self.system == request.messages[..*leading])
        {
            request
                .messages
                .splice(..*leading, self.system.iter().cloned());
            *leading = self.system.len();
        } else if state.child_bootstrap.is_some() {
            request.inherited_cache = None;
        }
    }

    pub(super) fn child_binding(
        &self,
        parent: &crate::session::tree::Session,
        child: &super::child_bootstrap::Data,
    ) -> Option<(InheritedCacheRoute, Value)> {
        if child.context.mode != crate::session::child_context::ChildContextMode::FrozenFork
            || child.role.is_some()
            || child.model["id"] != self.model
            || child.model["provider"] != self.provider
            || self.thinking != child.limits.reasoning_effort
            || parent.header["cwd"].as_str().map(std::path::Path::new)
                != Some(child.root.path.as_path())
        {
            return None;
        }
        let route = InheritedCacheRoute::capture_at(
            &parent.header,
            child.model["provider"].as_str()?,
            child.model["id"].as_str()?,
            parent.last_cache_route.as_ref(),
        )?;
        Some((route, serde_json::to_value(self).ok()?))
    }
}

struct Snapshot {
    generation: u64,
    leaf: Option<String>,
    basis: Arc<Basis>,
    client: Option<Arc<dyn Client>>,
}

#[derive(Default)]
pub(crate) struct State {
    latest: Option<String>,
    waiters: std::collections::BTreeMap<String,Vec<Reply>>,
    answer: Option<Result<Value,String>>,
    pub(super) sender: Option<mpsc::Sender<EngineCommand>>,
    parent: Option<Snapshot>,
    jobs: tokio::task::JoinSet<()>,
    policy: Warming,
    pending_warm: Option<(
        uuid::Uuid,
        tokio::task::JoinHandle<()>,
        ox_auth::AuthObservation,
        std::time::Instant,
    )>,
    warm_attempt: Option<String>,
    warm_origin: Option<(String, String, String)>,
}

impl State {
    pub(super) fn warming_state(&self) -> Value {
        let mut value=self.policy.observation();
        value["scheduled"]=json!(self.pending_warm.is_some());
        value["refreshing"]=json!(self.warm_attempt.is_some());
        value
    }
    pub(super) fn retire(&mut self) {
        self.latest=None;
        self.answer=None;
        self.waiters.clear();
        self.cancel_warm();
        self.policy = Warming::Off;
        self.warm_origin = None;
        self.parent = None;
        self.jobs.abort_all();
        while self.jobs.try_join_next().is_some() {}
    }

    pub(super) fn recall(&mut self, reply:Reply, previous:Option<&(String, bool)>) {
        if let Some(result)=&self.answer {let _=reply.send(result.clone());}
        else if let Some(pending)=self.latest.as_ref().and_then(|id|self.waiters.get_mut(id)) {pending.push(reply);}
        else if let Some((id, completed))=previous {
            let last_attempt=if *completed {"completed"} else {"unconfirmed"};
            let _=reply.send(Ok(json!({"state":"unavailable","sideSessionId":id,"lastAttempt":last_attempt,"journaled":false})));
        }
        else {let _=reply.send(Ok(json!({"state":"empty","journaled":false})));}
    }

    pub(super) fn complete(&mut self,id:String,result:Result<Value,String>) {
        if self.latest.as_ref()==Some(&id) {self.answer=Some(result.clone());}
        for waiter in self.waiters.remove(&id).unwrap_or_default() {let _=waiter.send(result.clone());}
    }

    fn cancel_warm(&mut self) {
        if let Some((_, timer, _, _)) = self.pending_warm.take() {
            timer.abort();
        }
        self.warm_attempt = None;
    }

    pub(super) fn basis_at(&self, entry: Option<&str>, generation: u64) -> Option<&Basis> {
        let snapshot = self.parent.as_ref()?;
        (snapshot.generation == generation && snapshot.leaf.as_deref() == entry)
            .then_some(snapshot.basis.as_ref())
    }
}

impl Drop for State {
    fn drop(&mut self) {
        self.cancel_warm();
    }
}

pub(super) fn remember(
    state: &mut AgentState,
    client: &impl Client,
    request: &Request,
    leading: usize,
) {
    state.side_questions.cancel_warm();
    let basis = Arc::new(Basis::capture(state, request, leading));
    state.subagents.fork_basis = Some(basis.clone());
    state.side_questions.parent = Some(Snapshot {
        generation: state.generation,
        leaf: state.session.leaf_id().map(str::to_owned),
        basis,
        client: client.shared_client(),
    });
}

pub(super) async fn start_idle(
    state: &mut AgentState,
    client: &impl Client,
    commands: &mut mpsc::Receiver<EngineCommand>,
    output: &mpsc::Sender<EngineEvent>,
    question: String,
    reply: Reply,
) {
    match super::response::prepare_request(state, commands, output).await {
        Ok((request, _)) => start(state, client, request, question, reply),
        Err(error) => {
            let _ = reply.send(Err(error));
        }
    }
}

pub(super) fn start_busy(state: &mut AgentState, question: String, reply: Reply) {
    if question.trim().is_empty() {state.side_questions.recall(reply,state.session.previous_side.as_ref());return;}
    let Some(snapshot) = state
        .side_questions
        .parent
        .as_ref()
        .filter(|s| s.generation == state.generation)
    else {
        state
            .deferred_commands
            .push_back(EngineCommand::SideQuestion { question, reply });
        return;
    };
    let Some(client) = snapshot.client.clone() else {
        state
            .deferred_commands
            .push_back(EngineCommand::SideQuestion { question, reply });
        return;
    };
    let path = match state.session.entries_to(snapshot.leaf.as_deref()) {
        Ok(path) => path,
        Err(error) => {
            let _ = reply.send(Err(error.to_string()));
            return;
        }
    };
    let mut messages = snapshot.basis.system.clone();
    messages.extend(crate::session::context::to_model(
        crate::session::context::from_entries(path),
    ));
    let request = Request {
        auth_policy: state.auth_policy.clone(),
        auth_dispatch: state.auth_dispatch,
        http: state.http,
        thinking: snapshot.basis.thinking.clone(),
        tools: snapshot.basis.tools.clone(),
        messages,
        websocket: state.transport == "websocket",
        ..Default::default()
    };
    start(state, client.as_ref(), request, question, reply);
}

fn start(
    state: &mut AgentState,
    client: &(impl Client + ?Sized),
    mut request: Request,
    question: String,
    reply: Reply,
) {
    let Some(sender) = state.side_questions.sender.clone() else {
        let _ = reply.send(Err("Side question owner closed".into()));
        return;
    };
    let native_id = uuid::Uuid::new_v4().to_string();
    if let Err(error) = state.session.record_execution("side_question_started", json!({"sideSessionId":native_id})) {
        eprintln!("Side question receipt: {error}");
    }
    state.side_questions.latest=Some(native_id.clone());
    state.side_questions.answer=None;
    state.side_questions.waiters.insert(native_id.clone(),vec![reply]);
    let parent = state.session.header["id"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let generation = state.generation;
    request.session_id = Some(native_id.clone());
    request.inherited_cache = state.provider_model.as_ref().and_then(|model| {
        InheritedCacheRoute::capture_at(
            &state.session.header,
            model["provider"].as_str()?,
            model["id"].as_str()?,
            state.session.last_cache_route.as_ref(),
        )
    });
    request.messages.push(json!({"role":"user","content":format!(
        "Answer this side question in text without using tools or continuing the main task.\n\n{question}")}));
    let fallback = client.shared_client();
    let (output, events) = mpsc::channel(128);
    let first = client.stream(request.clone(), output);
    while state.side_questions.jobs.try_join_next().is_some() {}
    state.side_questions.jobs.spawn(async move {
        let result = async {
            let mut outcome = collect(first, events, &sender, &parent, &native_id,"side_question").await?;
            if outcome.2 && outcome.0.trim().is_empty() {
                if let Some(client) = fallback {
                    request.tools.clear();
                    let (output, events) = mpsc::channel(128);
                    outcome = collect(client.stream(request, output), events, &sender, &parent, &native_id,"side_question").await?;
                }
            }
            if outcome.0.trim().is_empty() { return Err("The side question returned no text".into()); }
            Ok(json!({"question":question,"answer":outcome.0,"usage":outcome.1,"sideSessionId":native_id,
                "sessionGeneration":generation,"journaled":false}))
        }.await;
        let _=sender.send(EngineCommand::SideCompleted {id:native_id,result}).await;
    });
}

async fn collect(
    mut task: StreamTask,
    mut events: mpsc::Receiver<StreamEvent>,
    sender: &mpsc::Sender<EngineCommand>,
    parent: &str,
    side: &str,
    purpose: &'static str,
) -> Result<(String, Option<Value>, bool), String> {
    let attempt = uuid::Uuid::new_v4().to_string();
    let mut text = String::new();
    let mut usage = None;
    let mut routing = None;
    let mut next_warm = None;
    let mut tool = false;
    let mut done = false;
    let mut settled = None;
    let mut closed = false;
    while settled.is_none() || !closed {
        tokio::select! {
            result = &mut task, if settled.is_none() => settled = Some(result),
            event = events.recv(), if !closed => match event {
                None => closed = true,
                Some(StreamEvent::Token(delta)) => text.push_str(&delta),
                Some(StreamEvent::ToolArgument { .. } | StreamEvent::ToolCall { .. }) => tool = true,
                Some(StreamEvent::Metadata(meta)) => {
                    usage = meta.get("usage").filter(|usage| !usage.is_null()).cloned();
                    routing = meta.get("cacheRouting").cloned();
                    if purpose == "cache_warm" {
                        next_warm=quoted(&meta,None).map(|delay|delay.as_millis() as u64);
                    }
                }
                Some(StreamEvent::AuthDispatch { mut receipt, acknowledge }) => {
                    receipt["purpose"] = json!(purpose);
                    receipt["sideSessionId"] = json!(side);
                    receipt["sideAttemptId"] = json!(attempt);
                    let event = if receipt["eventKind"] == "auth_fallback" { "auth_fallback" } else { "auth_dispatch" };
                    sender.send(EngineCommand::SideReceipt { session: parent.into(), event, receipt, acknowledge })
                        .await.map_err(|_| "Side question owner closed")?;
                }
                Some(StreamEvent::Done) => done = true,
                Some(_) => {}
            }
        }
    }
    settled.ok_or("Side question ended before completion")??;
    if !done {
        return Err("Side question stream ended before completion".into());
    }
    let (acknowledge, recorded) = oneshot::channel();
    let event = if purpose == "cache_warm" {
        "cache_warm_usage"
    } else {
        "side_question_usage"
    };
    let receipt = json!({"purpose":purpose,"sideSessionId":side,"sideAttemptId":attempt,"usage":usage,"cacheRouting":routing,"nextWarmDelayMs":next_warm});
    sender
        .send(EngineCommand::SideReceipt {
            session: parent.into(),
            event,
            receipt,
            acknowledge,
        })
        .await
        .map_err(|_| "Side question owner closed")?;
    recorded
        .await
        .map_err(|_| "Side question receipt owner closed")??;
    Ok((text, usage, tool))
}

fn quoted(message: &Value, thinking: Option<&str>) -> Option<std::time::Duration> {
    ox_ai::prompt_cache::refresh_delay(
        message["provider"].as_str()?,
        message["model"].as_str()?,
        &message["providerUsage"],
        &message["usage"],
        message["usage"]["billingKind"] == "metered",
        thinking,
    )
}

pub(super) fn set_warming(state: &mut AgentState, policy: Warming) -> Value {
    state.side_questions.cancel_warm();
    state.side_questions.policy = policy;
    state.side_questions.warm_origin = None;
    if policy != Warming::Off {
        if let Some(message) = state
            .session
            .active_entries()
            .into_iter()
            .rev()
            .find_map(|entry| entry.get("message").filter(|m| m["role"] == "assistant"))
            .cloned()
        {
            let age = message["timestamp"]
                .as_i64()
                .and_then(|stamp| u64::try_from(stamp).ok())
                .map(|stamp| {
                    std::time::Duration::from_millis(
                        ox_ai::prompt_cache::now_ms().saturating_sub(stamp),
                    )
                });
            if let (Some(delay), Some(age)) = (quoted(&message, Some(&state.thinking())), age) {
                if let Some(remaining) = delay.checked_sub(age) {
                    schedule(
                        state,
                        remaining,
                        message
                            .pointer("/usage/cacheAccountRef")
                            .and_then(Value::as_str),
                    );
                }
            }
        }
    }
    let mut result = policy.observation();
    result["scheduled"] = json!(state.side_questions.pending_warm.is_some());
    result
}

pub(super) fn foreground_done(state: &mut AgentState, message: &Value) {
    if state.side_questions.policy == Warming::Off {
        return;
    }
    if let Some(delay) = quoted(message, Some(&state.thinking())) {
        schedule(
            state,
            delay,
            message
                .pointer("/usage/cacheAccountRef")
                .and_then(Value::as_str),
        );
    }
}

fn schedule(state: &mut AgentState, delay: std::time::Duration, expected_account: Option<&str>) {
    if !state.side_questions.policy.permits(state.running, delay)
        || state.child_limits.is_some()
        || InheritedCacheRoute::from_header(&state.session.header).is_some()
    {
        return;
    }
    let Some(snapshot) = state.side_questions.parent.as_ref() else {
        return;
    };
    let Some(account) = ox_auth::probe_auth_observation(&snapshot.basis.provider)
        .ok()
        .flatten()
    else {
        return;
    };
    if expected_account != Some(account.account_ref.as_str()) {
        return;
    }
    let origin = (
        snapshot.basis.provider.clone(),
        snapshot.basis.model.clone(),
        account.account_ref.clone(),
    );
    if state
        .side_questions
        .warm_origin
        .as_ref()
        .is_some_and(|old| old != &origin)
    {
        state.side_questions.cancel_warm();
        state.side_questions.policy = Warming::Off;
        state.side_questions.warm_origin = None;
        return;
    }
    state.side_questions.warm_origin = Some(origin);
    let Some(sender) = state.side_questions.sender.clone() else {
        return;
    };
    state.side_questions.cancel_warm();
    let token = uuid::Uuid::new_v4();
    let generation = state.generation;
    let timer = tokio::spawn(async move {
        tokio::time::sleep(delay).await;
        let _ = sender
            .send(EngineCommand::CacheWarmDue { generation, token })
            .await;
    });
    let expires = std::time::Instant::now()
        .checked_add(delay.saturating_add(delay / 4))
        .unwrap_or_else(std::time::Instant::now);
    state.side_questions.pending_warm = Some((token, timer, account, expires));
}

pub(super) fn warm_due(state: &mut AgentState, generation: u64, token: uuid::Uuid) {
    if state.generation != generation
        || !state
            .side_questions
            .pending_warm
            .as_ref()
            .is_some_and(|(id, _, _, _)| *id == token)
    {
        return;
    }
    let Some((_, _, account, expires)) = state.side_questions.pending_warm.take() else {
        return;
    };
    if std::time::Instant::now() >= expires {
        return;
    }
    if !state
        .side_questions
        .policy
        .permits(state.running, std::time::Duration::ZERO)
        || state.changing
        || state.shutdown
    {
        return;
    }
    let Some(snapshot) = state.side_questions.parent.as_ref() else {
        return;
    };
    let (Some(client), Some(sender)) =
        (snapshot.client.clone(), state.side_questions.sender.clone())
    else {
        return;
    };
    let Ok(path) = state.session.entries_to(snapshot.leaf.as_deref()) else {
        return;
    };
    let mut messages = snapshot.basis.system.clone();
    messages.extend(crate::session::context::to_model(
        crate::session::context::from_entries(path),
    ));
    let Some(parent) = state.session.header["id"].as_str().map(str::to_owned) else {
        return;
    };
    let request = Request {
        session_id: Some(parent.clone()),
        messages,
        tools: snapshot.basis.tools.clone(),
        auth_policy: crate::ai::auth_policy::AccountPolicy::PinnedAccount {
            provider_id: account.provider_id,
            owner_scope: account.owner_scope,
            account_ref: account.account_ref,
        },
        auth_dispatch: ox_auth::AuthDispatchPolicy::SendTime,
        http: state.http,
        thinking: snapshot.basis.thinking.clone(),
        max_output_tokens: Some(ox_ai::prompt_cache::REFRESH_OUTPUT_TOKENS),
        ..Default::default()
    };
    let side = token.to_string();
    state.side_questions.warm_attempt = Some(side.clone());
    state.side_questions.jobs.spawn(async move {
        let (out, events) = mpsc::channel(128);
        let _ = collect(
            client.stream(request, out),
            events,
            &sender,
            &parent,
            &side,
            "cache_warm",
        )
        .await;
    });
}

pub(super) fn warm_finished(state: &mut AgentState, receipt: &Value) {
    if state.side_questions.warm_attempt.as_deref() != receipt["sideSessionId"].as_str() {
        return;
    }
    state.side_questions.warm_attempt = None;
    if let Some(delay) = receipt["nextWarmDelayMs"].as_u64() {
        schedule(
            state,
            std::time::Duration::from_millis(delay),
            receipt
                .pointer("/usage/cacheAccountRef")
                .and_then(Value::as_str),
        );
    }
}
