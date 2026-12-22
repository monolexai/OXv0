use super::replay::Cursor;
use crate::Result;
use serde_json::{json, Value};
use std::{collections::VecDeque, sync::{Arc, Mutex}, time::Duration};
use tokio::{io::{AsyncWrite, AsyncWriteExt}, sync::{mpsc, watch, OwnedSemaphorePermit, Semaphore}};

pub(crate) const WRITE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy)]
pub(crate) struct Limits { pub bytes: usize, pub packet: usize, pub write_time: Duration }
impl Limits {
    pub(crate) fn observer() -> Self { Self { bytes:1024*1024, packet:256*1024, write_time:WRITE_TIMEOUT } }
    pub(crate) fn controller() -> Self { Self { bytes:16*1024*1024, packet:8*1024*1024+1, write_time:WRITE_TIMEOUT } }
    pub(crate) fn json(self) -> Value { json!({"bytes":self.bytes,"packetBytes":self.packet,"writeTimeoutMs":self.write_time.as_millis()}) }
}

#[derive(Clone, Default)]
pub(crate) struct Log(Arc<Mutex<VecDeque<Value>>>);
impl Log {
    pub(crate) fn snapshot(&self) -> Vec<Value> { self.0.lock().unwrap_or_else(|error| error.into_inner()).iter().cloned().collect() }
    fn push(&self, value: Value) {
        let mut rows = self.0.lock().unwrap_or_else(|error| error.into_inner());
        if rows.len() == 64 { rows.pop_front(); }
        rows.push_back(value);
    }
}

#[derive(Default)]
struct Progress { written: Option<Cursor>, enqueued: Option<Cursor>, first: Option<Cursor> }
struct State {
    id: String, role: &'static str, limits: Limits,
    bytes: Arc<Semaphore>,
    progress: Mutex<Progress>, closed: watch::Sender<Option<Value>>, log: Log,
}

pub(crate) struct Packet {
    bytes: Arc<[u8]>, cursor: Option<Cursor>,
    _bytes: OwnedSemaphorePermit,
}

#[derive(Clone)]
pub(crate) struct Sender { wire: mpsc::UnboundedSender<Packet>, state: Arc<State> }

pub(crate) fn channel(id: String, role: &'static str, limits: Limits, log: Log) -> (Sender, mpsc::UnboundedReceiver<Packet>) {
    let (wire, packets) = mpsc::unbounded_channel();
    let (closed, _) = watch::channel(None);
    let state = Arc::new(State { id, role, limits, bytes:Arc::new(Semaphore::new(limits.bytes)),
        progress:Mutex::new(Progress::default()), closed, log });
    (Sender { wire, state }, packets)
}

impl Sender {
    pub(crate) fn id(&self) -> &str { &self.state.id }
    pub(crate) fn is_closed(&self) -> bool { self.wire.is_closed() || self.state.closed.borrow().is_some() }
    pub(crate) fn closed(&self) -> watch::Receiver<Option<Value>> { self.state.closed.subscribe() }
    pub(crate) fn limits(&self) -> Limits { self.state.limits }
    pub(crate) fn snapshot(&self) -> Value {
        let progress = self.state.progress.lock().unwrap_or_else(|error| error.into_inner());
        json!({"connectionId":self.id(),"role":self.state.role,"limits":self.state.limits.json(),
            "queuedBytes":self.state.limits.bytes-self.state.bytes.available_permits(),
            "lastWrittenCursor":progress.written,"lastEnqueuedCursor":progress.enqueued,
            "disconnected":self.state.closed.borrow().is_some()})
    }
    pub(crate) fn close(&self, reason: &str, frontier: Option<Cursor>) {
        let progress = self.state.progress.lock().unwrap_or_else(|error| error.into_inner());
        let mut notice = None;
        self.state.closed.send_if_modified(|closed| {
            if closed.is_some() { return false; }
            let committed = frontier.or_else(|| progress.enqueued.clone());
            let first_missing = progress.written.as_ref().and_then(|written|
                committed.as_ref().filter(|cursor| cursor.session_id == written.session_id)
                    .map(|_| written.sequence + 1))
                .or_else(|| progress.first.as_ref().and_then(|first|
                    committed.as_ref().filter(|cursor| cursor.session_id == first.session_id).map(|_| first.sequence)))
                .filter(|first| committed.as_ref().is_some_and(|cursor| *first <= cursor.sequence));
            let value = json!({"type":"subscription_closed","connectionId":self.id(),"role":self.state.role,
                "reason":reason,"lastWrittenCursor":progress.written,"committedCursor":committed,
                "firstMissingSequence":first_missing,
                "recovery":"get_canonical_range_or_local_journal"});
            notice = Some(value.clone()); *closed = Some(value); true
        });
        drop(progress);
        if let Some(notice) = notice { self.state.log.push(notice); }
    }
    pub(crate) fn send(&self, bytes: Vec<u8>) -> Result<()> { self.send_shared(Arc::from(bytes)) }
    pub(crate) fn send_shared(&self, bytes: Arc<[u8]>) -> Result<()> {
        if self.is_closed() { return Err("connection_closed".into()); }
        let cursor = Cursor::from_packet(&bytes);
        let credit = match self.state.bytes.clone().try_acquire_many_owned(bytes.len().min(self.state.limits.bytes) as u32) {
            Ok(permit) => permit,
            Err(_) => { self.close("queue_bytes_exceeded", cursor); return Err("queue_bytes_exceeded".into()); }
        };
        if let Some(cursor) = &cursor {
            let mut progress = self.state.progress.lock().unwrap_or_else(|error| error.into_inner());
            if progress.enqueued.as_ref().is_none_or(|previous| previous.session_id != cursor.session_id) {
                progress.first = Cursor::first_in_packet(&bytes, &cursor.session_id).or_else(|| Some(cursor.clone()));
            }
            progress.enqueued = Some(cursor.clone());
        }
        let packet = Packet { bytes, cursor:cursor.clone(), _bytes:credit };
        if self.wire.send(packet).is_err() { self.close("queue_closed", cursor); return Err("queue_closed".into()); }
        Ok(())
    }
}

pub(crate) async fn write(
    mut output: impl AsyncWrite + Unpin,
    mut packets: mpsc::UnboundedReceiver<Packet>,
    sender: Sender,
    after: Option<Cursor>,
) -> Result<()> {
    let mut closed = sender.closed();
    loop {
        if closed.borrow().is_some() { return Ok(()); }
        let packet = tokio::select! {
            biased;
            _ = closed.changed() => return Ok(()),
            packet = packets.recv() => match packet { Some(packet) => packet, None => return Ok(()) },
        };
        if let Some((after, cursor)) = after.as_ref().zip(packet.cursor.as_ref()) {
            if after.session_id != cursor.session_id {
                sender.close("canonical_session_changed", Some(cursor.clone())); return Ok(());
            }
            if cursor.sequence <= after.sequence { continue; }
        }
        let unread = match after.as_ref() {
            Some(after) => Cursor::unread(&packet.bytes, after),
            None => std::borrow::Cow::Borrowed(&packet.bytes[..]),
        };
        let writing = async {
            output.write_all(&unread).await?;
            output.flush().await
        };
        let result = tokio::select! {
            biased;
            _ = closed.changed() => return Ok(()),
            result = tokio::time::timeout(sender.state.limits.write_time, writing) => result,
        };
        match result {
            Ok(Ok(())) => {
                if let Some(cursor) = &packet.cursor {
                    sender.state.progress.lock().unwrap_or_else(|error| error.into_inner()).written = Some(cursor.clone());
                }
            }
            Ok(Err(_)) => { sender.close("socket_write_failed", packet.cursor.clone()); return Ok(()); }
            Err(_) => { sender.close("socket_write_timeout", packet.cursor.clone()); return Ok(()); }
        }
    }
}

pub(crate) enum Output { Stdio(mpsc::Sender<Vec<u8>>), Socket(Sender) }
impl From<mpsc::Sender<Vec<u8>>> for Output { fn from(value: mpsc::Sender<Vec<u8>>) -> Self { Self::Stdio(value) } }
impl From<Sender> for Output { fn from(value: Sender) -> Self { Self::Socket(value) } }
impl Clone for Output {
    fn clone(&self) -> Self { match self { Self::Stdio(wire) => Self::Stdio(wire.clone()), Self::Socket(wire) => Self::Socket(wire.clone()) } }
}
impl Output {
    pub(crate) async fn send(&self, bytes: Vec<u8>) -> Result<()> {
        match self { Self::Stdio(wire) => wire.send(bytes).await.map_err(|_| "RPC output closed".into()), Self::Socket(wire) => wire.send(bytes) }
    }
}

