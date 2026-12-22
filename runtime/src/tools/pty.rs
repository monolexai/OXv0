use super::{process_group::TerminationReceipt, sandbox::Policy};
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, VecDeque};
use std::path::PathBuf;
use std::sync::{atomic::{AtomicBool, Ordering}, Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, watch, Notify};
use tokio::time::Instant;

#[cfg(unix)]
mod unix;
#[cfg(unix)]
use unix as native;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
use windows as native;

const COMMAND_CAPACITY: usize = 16;
const MAX_WAIT_MS: u64 = 1_000;
const SETTLE_TIMEOUT: Duration = Duration::from_secs(2);
const DRAIN_TIMEOUT: Duration = Duration::from_millis(100);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Owner {
    pub instance_id: String,
    pub session_id: String,
    pub generation: u64,
}

#[derive(Clone, Debug)]
pub struct Admission {
    pub sandbox: Policy,
    pub operation_id: String,
}

#[derive(Clone, Debug)]
pub struct Limits {
    pub max_sessions: usize,
    pub max_retained: usize,
    pub output_bytes: usize,
    pub max_read_bytes: usize,
    pub max_write_bytes: usize,
    pub idle_timeout: Duration,
    pub lifetime: Duration,
    pub write_timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self { max_sessions: 8, max_retained: 32, output_bytes: 256 * 1024,
            max_read_bytes: 16 * 1024, max_write_bytes: 64 * 1024,
            idle_timeout: Duration::from_secs(120), lifetime: Duration::from_secs(600),
            write_timeout: Duration::from_secs(2) }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Handle {
    pub instance_id: String,
    pub session_id: String,
    pub generation: u64,
    pub operation_id: String,
    pub effect_id: String,
}

#[derive(Clone, Copy, Debug)]
enum EndReason {
    Exited, Eof, Closed, Cancelled, IdleTimeout, LifetimeTimeout, WriteTimeout,
    OwnerShutdown, OwnerDropped, ActorDropped, IoError,
}

impl EndReason {
    fn name(self) -> &'static str {
        match self {
            Self::Exited => "exited", Self::Eof => "eof", Self::Closed => "closed",
            Self::Cancelled => "cancelled", Self::IdleTimeout => "idle_timeout",
            Self::LifetimeTimeout => "lifetime_timeout", Self::WriteTimeout => "write_timeout",
            Self::OwnerShutdown => "owner_shutdown", Self::OwnerDropped => "owner_dropped",
            Self::ActorDropped => "actor_dropped", Self::IoError => "io_error",
        }
    }
}

struct State {
    bytes: VecDeque<u8>,
    total: u64,
    ended: bool,
    output_complete: bool,
    reason: Option<EndReason>,
    termination: Option<TerminationReceipt>,
    error: Option<String>,
    last_activity: Instant,
    rows: u16,
    cols: u16,
}

struct Entry {
    handle: Handle,
    created: Instant,
    state: Mutex<State>,
    changed: Notify,
    activity: Notify,
    commands: mpsc::Sender<Command>,
    stop: watch::Sender<Option<EndReason>>,
    output_bytes: usize,
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(|error| error.into_inner())
}

impl Entry {
    fn settled(&self) -> bool {
        let state = lock(&self.state);
        state.ended && state.termination.as_ref().is_some_and(|receipt| receipt.reaped && !receipt.custody_uncertain)
    }

    fn stop(&self, reason: EndReason) {
        self.stop.send_if_modified(|value| {
            if value.is_some() { false } else { *value = Some(reason); true }
        });
    }

    fn touch(&self) {
        lock(&self.state).last_activity = Instant::now();
        self.activity.notify_one();
    }

    fn append(&self, bytes: &[u8]) {
        let mut state = lock(&self.state);
        state.total = state.total.saturating_add(bytes.len() as u64);
        let excess = state.bytes.len().saturating_add(bytes.len()).saturating_sub(self.output_bytes);
        let discard = excess.min(state.bytes.len());
        state.bytes.drain(..discard);
        state.bytes.extend(&bytes[excess.saturating_sub(discard)..]);
        drop(state);
        self.changed.notify_waiters();
    }

    fn snapshot(&self, offset: Option<u64>, max_bytes: usize) -> crate::Result<Value> {
        let closing = self.stop.borrow().is_some();
        let state = lock(&self.state);
        let first = state.total - state.bytes.len() as u64;
        let requested = offset.unwrap_or(first);
        if requested > state.total { return Err("PTY output offset is beyond available output".into()); }
        let start = requested.max(first);
        let bytes: Vec<u8> = state.bytes.iter().skip((start - first) as usize).take(max_bytes).copied().collect();
        let next = start + bytes.len() as u64;
        Ok(json!({
            "handle": self.handle, "status": if state.ended { "ended" } else if closing { "closing" } else { "running" },
            "reason": state.reason.map(EndReason::name), "termination": state.termination,
            "error": state.error, "rows": state.rows, "cols": state.cols,
            "output": String::from_utf8_lossy(&bytes),
            "output_base64": base64::engine::general_purpose::STANDARD.encode(&bytes),
            "start_offset": start, "next_offset": next, "available_from": first,
            "available_to": state.total, "dropped_bytes": first,
            "missed_bytes": start - requested, "has_more": next < state.total,
            "output_complete": state.output_complete,
            "unread_tail_possible": state.ended && !state.output_complete,
            "cancelled": matches!(state.reason, Some(EndReason::Cancelled)),
            "timed_out": matches!(state.reason, Some(EndReason::IdleTimeout | EndReason::LifetimeTimeout | EndReason::WriteTimeout)),
            "custody_uncertain": (!state.ended && closing) || state.termination.as_ref().is_some_and(|receipt| receipt.custody_uncertain),
        }))
    }

    fn finish(&self, reason: EndReason, receipt: TerminationReceipt, error: Option<String>, output_complete: bool) {
        let mut state = lock(&self.state);
        state.ended = true;
        state.output_complete = output_complete;
        state.reason = Some(reason);
        state.termination = Some(receipt);
        state.error = error;
        drop(state);
        self.changed.notify_waiters();
    }
}

enum Command {
    Write { bytes: Vec<u8>, reply: oneshot::Sender<Result<usize, String>> },
    Resize { rows: u16, cols: u16, reply: oneshot::Sender<Result<usize, String>> },
}

pub struct PtyManager {
    owner: Owner,
    limits: Limits,
    entries: Mutex<BTreeMap<String, Arc<Entry>>>,
    closed: AtomicBool,
}

impl PtyManager {
    pub fn new(owner: Owner, limits: Limits) -> Self {
        Self { owner, limits, entries: Mutex::new(BTreeMap::new()), closed: AtomicBool::new(false) }
    }

    pub async fn execute(
        &self, name: &str, arguments: Value, cwd: PathBuf, admission: Admission,
        mut cancel: watch::Receiver<bool>,
    ) -> crate::Result<Value> {
        if *cancel.borrow() { return Err("PTY call cancelled before admission".into()); }
        if self.closed.load(Ordering::Acquire) { return Err("PTY manager is shut down".into()); }
        match name {
            "pty_run" => {
                let args: RunArgs = serde_json::from_value(arguments)?;
                let wait = wait_duration(args.wait_ms)?;
                let entry = self.start(args, cwd, admission)?;
                self.observe(entry, None, self.limits.max_read_bytes, wait, true, &mut cancel).await
            }
            "pty_read" => {
                let args: ReadArgs = serde_json::from_value(arguments)?;
                let entry = self.lookup(&args.handle)?;
                let limit = self.read_limit(args.max_bytes);
                let wait = wait_duration(args.wait_ms)?;
                entry.snapshot(args.offset, 0)?;
                self.observe(entry, args.offset, limit, wait, false, &mut cancel).await
            }
            "pty_write" => {
                let args: WriteArgs = serde_json::from_value(arguments)?;
                let entry = self.lookup(&args.handle)?;
                self.check_running(&entry)?;
                let bytes = self.input_bytes(args.data, args.data_base64)?;
                let limit = self.read_limit(args.max_bytes);
                let wait = wait_duration(args.wait_ms)?;
                entry.snapshot(args.offset, 0)?;
                let (reply, response) = oneshot::channel();
                let written = self.command(&entry, Command::Write { bytes, reply }, response, &mut cancel).await?;
                let mut value = self.observe(entry, args.offset, limit, wait, true, &mut cancel).await?;
                value["written_bytes"] = json!(written);
                Ok(value)
            }
            "pty_resize" => {
                let args: ResizeArgs = serde_json::from_value(arguments)?;
                size(args.rows, args.cols)?;
                let entry = self.lookup(&args.handle)?;
                self.check_running(&entry)?;
                let (reply, response) = oneshot::channel();
                self.command(&entry, Command::Resize { rows: args.rows, cols: args.cols, reply }, response, &mut cancel).await?;
                checked_snapshot(&entry, None, 0)
            }
            "pty_close" => {
                let args: HandleArgs = serde_json::from_value(arguments)?;
                let entry = self.lookup(&args.handle)?;
                entry.stop(EndReason::Closed);
                settle(&entry, Instant::now() + SETTLE_TIMEOUT).await;
                checked_snapshot(&entry, None, self.limits.max_read_bytes)
            }
            "pty_list" => {
                let _: EmptyArgs = serde_json::from_value(arguments)?;
                let entries: Vec<_> = lock(&self.entries).values().cloned().collect();
                let mut sessions = Vec::with_capacity(entries.len());
                for entry in entries { sessions.push(entry.snapshot(None, 0)?); }
                Ok(json!({"owner": self.owner, "sessions": sessions}))
            }
            _ => Err(format!("unknown model-tool PTY tool: {name}").into()),
        }
    }

    fn start(&self, args: RunArgs, cwd: PathBuf, admission: Admission) -> crate::Result<Arc<Entry>> {
        if args.command.is_empty() || args.command.len() > self.limits.max_write_bytes {
            return Err("PTY command is empty or exceeds the input byte limit".into());
        }
        let rows = args.rows.unwrap_or(24);
        let cols = args.cols.unwrap_or(80);
        size(rows, cols)?;
        let idle = bounded_duration(args.idle_ms, self.limits.idle_timeout, "idle_ms")?;
        let lifetime = bounded_duration(args.lifetime_ms, self.limits.lifetime, "lifetime_ms")?;
        let mut entries = lock(&self.entries);
        if self.closed.load(Ordering::Acquire) { return Err("PTY manager is shut down".into()); }
        if entries.values().filter(|entry| !entry.settled()).count() >= self.limits.max_sessions {
            return Err("model-tool PTY process capacity is full".into());
        }
        while entries.len() >= self.limits.max_retained {
            let oldest = entries.values().filter(|entry| entry.settled())
                .min_by_key(|entry| entry.created).map(|entry| entry.handle.effect_id.clone());
            let Some(oldest) = oldest else { break; };
            entries.remove(&oldest);
        }
        let handle = Handle { instance_id: self.owner.instance_id.clone(), session_id: self.owner.session_id.clone(),
            generation: self.owner.generation, operation_id: admission.operation_id.clone(),
            effect_id: uuid::Uuid::new_v4().to_string() };
        let (terminal, child) = native::spawn(args.command, &cwd, &self.owner.session_id, admission.sandbox, rows, cols)?;
        let (commands, input) = mpsc::channel(COMMAND_CAPACITY);
        let (stop, stopped) = watch::channel(None);
        let now = Instant::now();
        let entry = Arc::new(Entry { handle, created: now,
            state: Mutex::new(State { bytes: VecDeque::new(), total: 0, ended: false, output_complete: false,
                reason: None, termination: None, error: None, last_activity: now, rows, cols }),
            changed: Notify::new(), activity: Notify::new(), commands, stop, output_bytes: self.limits.output_bytes });
        entries.insert(entry.handle.effect_id.clone(), Arc::clone(&entry));
        tokio::spawn(session(Arc::clone(&entry), terminal, child, input, stopped, idle, lifetime, self.limits.write_timeout));
        Ok(entry)
    }

    fn lookup(&self, handle: &Handle) -> crate::Result<Arc<Entry>> {
        if handle.instance_id != self.owner.instance_id || handle.session_id != self.owner.session_id
            || handle.generation != self.owner.generation {
            return Err("foreign or stale model-tool PTY owner/generation".into());
        }
        let entry = lock(&self.entries).get(&handle.effect_id).cloned().ok_or("unknown or expired model-tool PTY handle")?;
        Ok(entry)
    }

    fn check_running(&self, entry: &Entry) -> crate::Result<()> {
        if lock(&entry.state).ended { return Err("model-tool PTY has ended".into()); }
        Ok(())
    }

    fn read_limit(&self, value: Option<usize>) -> usize {
        value.unwrap_or(self.limits.max_read_bytes).min(self.limits.max_read_bytes)
    }

    fn input_bytes(&self, data: Option<String>, encoded: Option<String>) -> crate::Result<Vec<u8>> {
        let bytes = match (data, encoded) {
            (Some(data), None) if data.len() <= self.limits.max_write_bytes => data.into_bytes(),
            (None, Some(encoded)) if encoded.len() <= self.limits.max_write_bytes.div_ceil(3) * 4 => {
                base64::engine::general_purpose::STANDARD.decode(encoded)?
            }
            _ => return Err("PTY write requires exactly one bounded data or data_base64 field".into()),
        };
        if bytes.len() > self.limits.max_write_bytes { return Err("PTY write exceeds the input byte budget".into()); }
        Ok(bytes)
    }

    async fn command(&self, entry: &Arc<Entry>, command: Command,
        response: oneshot::Receiver<Result<usize, String>>, cancel: &mut watch::Receiver<bool>,
    ) -> crate::Result<usize> {
        if *cancel.borrow() { return Err("PTY call cancelled before input admission".into()); }
        entry.commands.send(command).await.map_err(|_| "PTY command queue is full or closed")?;
        let mut guard = CloseOnDrop::new(Arc::clone(entry));
        entry.touch();
        let result = tokio::select! {
            biased;
            _ = cancelled(cancel) => { entry.stop(EndReason::Cancelled); Err("PTY operation cancelled after admission".to_string()) },
            result = response => result.unwrap_or_else(|_| Err("PTY operation reply lost after admission".into())),
            _ = tokio::time::sleep(self.limits.write_timeout) => {
                entry.stop(EndReason::WriteTimeout); Err("PTY operation deadline exceeded after admission".into())
            },
        };
        match result {
            Ok(count) => { guard.armed = false; Ok(count) }
            Err(error) => {
                entry.stop(EndReason::IoError);
                settle(entry, Instant::now() + SETTLE_TIMEOUT).await;
                guard.armed = false;
                Err(uncertain(format!("{error}; receipt={}", entry.snapshot(None, 0)?)))
            }
        }
    }

    async fn observe(&self, entry: Arc<Entry>, offset: Option<u64>, max_bytes: usize,
        wait: Duration, effect: bool, cancel: &mut watch::Receiver<bool>,
    ) -> crate::Result<Value> {
        let mut guard = CloseOnDrop::new(Arc::clone(&entry));
        entry.touch();
        let deadline = Instant::now() + wait;
        loop {
            if *cancel.borrow() {
                entry.stop(EndReason::Cancelled);
                settle(&entry, Instant::now() + SETTLE_TIMEOUT).await;
                guard.armed = false;
                return checked_snapshot(&entry, offset, max_bytes);
            }
            let changed = entry.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let value = entry.snapshot(offset, max_bytes)?;
            if value["status"] == "ended" || value["next_offset"] != value["start_offset"] || Instant::now() >= deadline {
                guard.armed = false;
                return if effect { check_receipt(value) } else { Ok(value) };
            }
            tokio::select! {
                biased;
                _ = cancelled(cancel) => {
                    entry.stop(EndReason::Cancelled);
                    settle(&entry, Instant::now() + SETTLE_TIMEOUT).await;
                    guard.armed = false;
                    return checked_snapshot(&entry, offset, max_bytes);
                },
                _ = changed => {},
                _ = tokio::time::sleep_until(deadline) => {},
            }
        }
    }

    pub async fn shutdown(&self) -> Vec<Value> {
        self.request_shutdown();
        let entries: Vec<_> = lock(&self.entries).values().cloned().collect();
        let deadline = Instant::now() + SETTLE_TIMEOUT;
        let mut receipts = Vec::with_capacity(entries.len());
        for entry in entries {
            settle(&entry, deadline).await;
            let mut value = entry.snapshot(None, 0).expect("metadata has a valid output offset");
            if value["status"] != "ended" { value["custody_uncertain"] = json!(true); }
            receipts.push(value);
        }
        receipts
    }

    pub fn request_shutdown(&self) {
        self.closed.store(true, Ordering::Release);
        for entry in lock(&self.entries).values() { entry.stop(EndReason::OwnerShutdown); }
    }
}

impl Drop for PtyManager {
    fn drop(&mut self) {
        for entry in lock(&self.entries).values() { entry.stop(EndReason::OwnerDropped); }
    }
}

struct CloseOnDrop { entry: Arc<Entry>, armed: bool }
impl CloseOnDrop {
    fn new(entry: Arc<Entry>) -> Self { Self { entry, armed: true } }
}
impl Drop for CloseOnDrop {
    fn drop(&mut self) { if self.armed { self.entry.stop(EndReason::Cancelled); } }
}

fn uncertain(message: String) -> Box<dyn std::error::Error + Send + Sync> {
    Box::new(super::worker::Uncertain(message))
}

fn check_receipt(value: Value) -> crate::Result<Value> {
    if value["custody_uncertain"] == true { return Err(uncertain(format!("PTY cleanup remains uncertain; receipt={value}"))); }
    if !value["error"].is_null() { return Err(uncertain(format!("PTY effect/output observation failed; inspect the receipt before retrying: {value}"))); }
    Ok(value)
}

fn checked_snapshot(entry: &Entry, offset: Option<u64>, max_bytes: usize) -> crate::Result<Value> {
    check_receipt(entry.snapshot(offset, max_bytes)?)
}

async fn cancelled(cancel: &mut watch::Receiver<bool>) {
    loop {
        if *cancel.borrow_and_update() { return; }
        if cancel.changed().await.is_err() { return; }
    }
}

async fn settle(entry: &Entry, deadline: Instant) {
    loop {
        let changed = entry.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if lock(&entry.state).ended || Instant::now() >= deadline { return; }
        tokio::select! { _ = changed => {}, _ = tokio::time::sleep_until(deadline) => return }
    }
}

struct PendingWrite {
    bytes: Vec<u8>, written: usize, deadline: Instant,
    reply: oneshot::Sender<Result<usize, String>>,
}

struct ActorGuard { entry: Arc<Entry>, finished: bool }
impl Drop for ActorGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.entry.finish(EndReason::ActorDropped,
                TerminationReceipt { custody_uncertain: true, ..Default::default() },
                Some("PTY actor dropped; exact child custody transfers to its native cleanup owner".into()), false);
        }
    }
}

async fn session(entry: Arc<Entry>, terminal: native::Terminal, mut child: native::Child,
    mut commands: mpsc::Receiver<Command>, mut stop: watch::Receiver<Option<EndReason>>,
    idle: Duration, lifetime: Duration, write_timeout: Duration,
) {
    let mut guard = ActorGuard { entry: Arc::clone(&entry), finished: false };
    let mut buffer = [0u8; 8192];
    let mut pending: Option<PendingWrite> = None;
    let mut error = None;
    let reason = loop {
        if let Some(reason) = *stop.borrow_and_update() { break reason; }
        let idle_deadline = lock(&entry.state).last_activity + idle;
        let write_deadline = pending.as_ref().map(|write| write.deadline).unwrap_or(entry.created + lifetime);
        tokio::select! {
            biased;
            _ = stop.changed() => { if stop.has_changed().is_err() { break EndReason::OwnerDropped; } },
            _ = tokio::time::sleep_until(entry.created + lifetime) => break EndReason::LifetimeTimeout,
            _ = tokio::time::sleep_until(idle_deadline) => break EndReason::IdleTimeout,
            _ = tokio::time::sleep_until(write_deadline), if pending.is_some() => break EndReason::WriteTimeout,
            status = child.wait() => {
                if let Err(failure) = status { error = Some(failure.to_string()); break EndReason::IoError; }
                break EndReason::Exited;
            },
            _ = entry.activity.notified() => {},
            command = commands.recv(), if pending.is_none() => match command {
                Some(Command::Write { bytes, reply }) => {
                    if reply.is_closed() { break EndReason::Cancelled; }
                    if bytes.is_empty() { let _ = reply.send(Ok(0)); }
                    else { pending = Some(PendingWrite { bytes, written: 0, deadline: Instant::now() + write_timeout, reply }); }
                }
                Some(Command::Resize { rows, cols, reply }) => {
                    if reply.is_closed() { break EndReason::Cancelled; }
                    let result = terminal.resize(rows, cols).map(|()| {
                        let mut state = lock(&entry.state); state.rows = rows; state.cols = cols; 0
                    }).map_err(|failure| failure.to_string());
                    let _ = reply.send(result);
                }
                None => break EndReason::OwnerDropped,
            },
            result = async { let write = pending.as_ref().expect("guarded pending write"); terminal.write(&write.bytes[write.written..]).await }, if pending.is_some() => {
                let write = pending.as_mut().expect("guarded pending write");
                match result {
                    Ok(0) => { error = Some(format!("PTY write made no progress after {} bytes", write.written)); break EndReason::IoError; }
                    Ok(count) => {
                        write.written += count;
                        if write.written == write.bytes.len() {
                            let write = pending.take().unwrap();
                            if write.reply.send(Ok(write.written)).is_err() { break EndReason::Cancelled; }
                        }
                    }
                    Err(failure) => { error = Some(format!("PTY input failed after {} bytes: {failure}", write.written)); break EndReason::IoError; }
                }
            },
            result = terminal.read(&mut buffer) => match result {
                Ok(0) => break EndReason::Eof,
                Ok(count) => entry.append(&buffer[..count]),
                Err(failure) => { error = Some(failure.to_string()); break EndReason::IoError; }
            },
        }
    };
    commands.close();
    let mut output_complete = false;
    let mut output_failed = false;
    let receipt = {
        let cleanup = child.terminate();
        tokio::pin!(cleanup);
        loop {
            tokio::select! {
                biased;
                receipt = &mut cleanup => break receipt,
                result = terminal.read(&mut buffer), if !output_complete && !output_failed => match result {
                    Ok(0) => output_complete = true,
                    Ok(count) => entry.append(&buffer[..count]),
                    Err(failure) => {
                        output_failed = true;
                        error.get_or_insert_with(|| format!("PTY output drain during cleanup failed: {failure}"));
                    }
                },
            }
        }
    };
    let drain_deadline = Instant::now() + DRAIN_TIMEOUT;
    while !output_complete && !output_failed {
        match tokio::time::timeout_at(drain_deadline, terminal.read(&mut buffer)).await {
            Ok(Ok(count)) if count > 0 => entry.append(&buffer[..count]),
            Ok(Ok(_)) => output_complete = true,
            Ok(Err(failure)) => {
                error.get_or_insert_with(|| format!("PTY final output drain failed: {failure}"));
                break;
            }
            Err(_) => {
                error.get_or_insert_with(|| "PTY final output drain deadline expired; an unread tail may remain".into());
                break;
            }
        }
    }
    drop(terminal);
    entry.finish(reason, receipt, error, output_complete);
    guard.finished = true;
    if let Some(write) = pending {
        let _ = write.reply.send(Err(format!("PTY {} after {} input bytes", reason.name(), write.written)));
    }
    while let Ok(command) = commands.try_recv() {
        let reply = match command { Command::Write { reply, .. } | Command::Resize { reply, .. } => reply };
        let _ = reply.send(Err(format!("PTY {} before queued operation", reason.name())));
    }
}

fn size(rows: u16, cols: u16) -> crate::Result<()> {
    if rows == 0 || cols == 0 || rows > 1000 || cols > 1000 { return Err("PTY rows and cols must be 1..1000".into()); }
    Ok(())
}

fn wait_duration(value: Option<u64>) -> crate::Result<Duration> {
    let ms = value.unwrap_or(50);
    if ms > MAX_WAIT_MS { return Err("PTY wait_ms must be 0..1000".into()); }
    Ok(Duration::from_millis(ms))
}

fn bounded_duration(value: Option<u64>, ceiling: Duration, name: &str) -> crate::Result<Duration> {
    let value = value.map(Duration::from_millis).unwrap_or(ceiling);
    if value.is_zero() || value > ceiling { return Err(format!("PTY {name} must be positive and within the configured ceiling").into()); }
    Ok(value)
}

#[derive(Deserialize)]
struct RunArgs { command: String, rows: Option<u16>, cols: Option<u16>, wait_ms: Option<u64>, idle_ms: Option<u64>, lifetime_ms: Option<u64> }
#[derive(Deserialize)]
struct ReadArgs { handle: Handle, offset: Option<u64>, max_bytes: Option<usize>, wait_ms: Option<u64> }
#[derive(Deserialize)]
struct WriteArgs { handle: Handle, data: Option<String>, data_base64: Option<String>, offset: Option<u64>, max_bytes: Option<usize>, wait_ms: Option<u64> }
#[derive(Deserialize)]
struct ResizeArgs { handle: Handle, rows: u16, cols: u16 }
#[derive(Deserialize)]
struct HandleArgs { handle: Handle }
#[derive(Deserialize)]
struct EmptyArgs {}

pub fn is_tool(name: &str) -> bool {
    matches!(name, "pty_run" | "pty_write" | "pty_read" | "pty_resize" | "pty_close" | "pty_list")
}

pub fn definitions() -> Vec<Value> {
    let handle = json!({"type":"object","additionalProperties":false,
        "required":["instance_id","session_id","generation","operation_id","effect_id"],
        "properties":{"instance_id":{"type":"string"},"session_id":{"type":"string"},
            "generation":{"type":"integer"},"operation_id":{"type":"string"},"effect_id":{"type":"string"}}});
    let mut result = Vec::new();
    for (name, description, required, properties) in [
        ("pty_run", "Start a bounded persistent model-tool PTY command. Returns an owned handle and output offsets; use pty_write/read for continuation. This cannot attach to external CLI terminals.", json!(["command"]), json!({"command":{"type":"string"},"rows":{"type":"integer","minimum":1,"maximum":1000},"cols":{"type":"integer","minimum":1,"maximum":1000},"wait_ms":{"type":"integer","minimum":0,"maximum":1000},"idle_ms":{"type":"integer","minimum":1},"lifetime_ms":{"type":"integer","minimum":1}})),
        ("pty_write", "Write input to the exact PTY handle after current execution approval. Set exactly one of data or data_base64. Include the previous next_offset to read only new output. Never retry an uncertain write automatically.", json!(["handle"]), json!({"handle":handle,"data":{"type":"string"},"data_base64":{"type":"string"},"offset":{"type":"integer","minimum":0},"max_bytes":{"type":"integer","minimum":1},"wait_ms":{"type":"integer","minimum":0,"maximum":1000}})),
        ("pty_read", "Read a bounded PTY output window without consuming it. Pass the previous next_offset; missed_bytes reports output already discarded by the finite buffer.", json!(["handle"]), json!({"handle":handle,"offset":{"type":"integer","minimum":0},"max_bytes":{"type":"integer","minimum":1},"wait_ms":{"type":"integer","minimum":0,"maximum":1000}})),
        ("pty_resize", "Resize only this exact model-tool PTY; continuation policy must still match its start policy.", json!(["handle","rows","cols"]), json!({"handle":handle,"rows":{"type":"integer","minimum":1,"maximum":1000},"cols":{"type":"integer","minimum":1,"maximum":1000}})),
        ("pty_close", "Terminate this owned PTY and its same-group descendants, returning the child reap receipt. Other terminals are outside this handle's authority.", json!(["handle"]), json!({"handle":handle})),
        ("pty_list", "List bounded current-generation model-tool PTY handles and termination metadata.", json!([]), json!({})),
    ] {
        result.push(json!({"type":"function","function":{"name":name,"description":description,
            "parameters":{"type":"object","additionalProperties":false,"required":required,"properties":properties}}}));
    }
    result
}

