use super::{digest, Identity, ServerConfig, Uncertain, MAX_FRAME_BYTES};
use crate::tools::process_group::ToolProcess;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::process::Stdio;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{ChildStdin, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

const VERSION: &str = "2025-11-25";

pub(super) struct RemoteTool {
    pub name: String,
    pub description: String,
    pub parameters: Value,
}

pub(super) struct Reply {
    pub request_id: u64,
    pub value: Result<Value, i64>,
}

enum Job {
    Call {
        name: String,
        arguments: Value,
        cancel: watch::Receiver<bool>,
        reply: oneshot::Sender<crate::Result<Reply>>,
    },
}

pub(super) struct Handle {
    pub identity: Identity,
    commands: mpsc::Sender<Job>,
    stop: watch::Sender<bool>,
    finished: watch::Receiver<Option<Value>>,
    live: Arc<AtomicBool>,
}

pub(super) struct DeliveryGuard<'a> {
    handle: &'a Handle,
    armed: bool,
}

impl DeliveryGuard<'_> {
    pub fn delivered(mut self) {
        self.armed = false;
    }
}

impl Drop for DeliveryGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.handle.request_shutdown();
        }
    }
}

impl Handle {
    pub fn is_live(&self) -> bool {
        self.live.load(Ordering::Acquire)
    }

    pub fn delivery_guard(&self) -> DeliveryGuard<'_> {
        DeliveryGuard {
            handle: self,
            armed: true,
        }
    }

    pub async fn call(
        &self,
        name: String,
        arguments: Value,
        cancel: watch::Receiver<bool>,
    ) -> crate::Result<Reply> {
        if *cancel.borrow() || cancel.has_changed().is_err() {
            return Err("MCP request cancelled before admission; request was not sent".into());
        }
        if !self.is_live() {
            return Err(
                "MCP connection is stale or closed; explicit reinitialization is required".into(),
            );
        }
        let (reply, result) = oneshot::channel();
        self.commands
            .send(Job::Call {
                name,
                arguments,
                cancel,
                reply,
            })
            .await
            .map_err(|_| "MCP connection is unavailable or busy; request was not queued")?;
        let guard = self.delivery_guard();
        let received = result
            .await
            .map_err(|_| "MCP connection ended before request admission")?;
        guard.delivered();
        received
    }

    pub fn request_shutdown(&self) {
        self.live.store(false, Ordering::Release);
        let _ = self.stop.send(true);
    }

    pub async fn stopped(&self) {
        let mut signal = self.stop.subscribe();
        cancelled(&mut signal).await;
    }

    pub async fn shutdown(&self) -> Value {
        self.request_shutdown();
        let mut finished = self.finished.clone();
        let receipt = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if let Some(receipt) = finished.borrow().clone() {
                    return receipt;
                }
                if finished.changed().await.is_err() {
                    return json!({"server":self.identity.server,"cleanup":"owner_dropped"});
                }
            }
        })
        .await;
        receipt.unwrap_or_else(
            |_| json!({"server":self.identity.server,"cleanup":"pending","custodyUncertain":true}),
        )
    }
}

struct Pending {
    id: u64,
    effect: bool,
    attempted: bool,
    cancellable: bool,
}

struct Failure {
    reason: &'static str,
    request_id: Option<u64>,
    possible_effect: bool,
}

struct Reader(tokio::task::JoinHandle<()>);
impl Drop for Reader {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Connection {
    identity: Identity,
    process: Option<ToolProcess>,
    stdin: Option<ChildStdin>,
    incoming: mpsc::Receiver<Result<Value, &'static str>>,
    reader: Reader,
    stop: watch::Receiver<bool>,
    pending: Option<Pending>,
    next_id: u64,
}

pub(super) async fn connect(
    server: ServerConfig,
    mut cancel: watch::Receiver<bool>,
    overall_deadline: Instant,
) -> crate::Result<(Handle, Vec<RemoteTool>)> {
    if *cancel.borrow() || cancel.has_changed().is_err() {
        return Err("MCP initialization cancelled before launch".into());
    }
    let deadline =
        overall_deadline.min(Instant::now() + Duration::from_millis(server.startup_timeout_ms));
    if Instant::now() >= deadline {
        return Err("MCP initialization deadline exceeded before launch".into());
    }
    let mut command = Command::new(&server.command);
    command
        .args(&server.args)
        .current_dir(&server.cwd)
        .env_clear()
        .env("PATH", "/usr/bin:/bin:/usr/sbin:/sbin")
        .env("LANG", "en_US.UTF-8")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    #[cfg(windows)]
    if let Some(root) = std::env::var_os("SystemRoot") {
        command.env("SystemRoot", root);
    }
    let mut process =
        ToolProcess::spawn(&mut command).map_err(|_| "MCP server could not be launched")?;
    let stdin = process.take_stdin().ok_or("MCP server stdin unavailable")?;
    let stdout = process
        .take_stdout()
        .ok_or("MCP server stdout unavailable")?;
    let (frames, incoming) = mpsc::channel(4);
    let reader = Reader(tokio::spawn(read_frames(stdout, frames)));
    let (stop, signal) = watch::channel(false);
    let mut connection = Connection {
        identity: Identity {
            server: server.name,
            generation: uuid::Uuid::new_v4().to_string(),
            revision: String::new(),
        },
        process: Some(process),
        stdin: Some(stdin),
        incoming,
        reader,
        stop: signal,
        pending: None,
        next_id: 1,
    };
    let discovered = connection.discover(deadline, &mut cancel).await;
    let tools = match discovered {
        Ok(tools) => tools,
        Err(failure) => {
            connection.cancel_pending().await;
            let receipt = connection.close().await;
            return Err(format!(
                "MCP initialization failed for {}: {}; cleanup={receipt}",
                connection.identity.server, failure.reason
            )
            .into());
        }
    };
    let (commands, jobs) = mpsc::channel(1);
    let (completion, finished) = watch::channel(None);
    let live = Arc::new(AtomicBool::new(true));
    let handle = Handle {
        identity: connection.identity.clone(),
        commands,
        stop,
        finished,
        live: live.clone(),
    };
    tokio::spawn(connection.serve(
        jobs,
        completion,
        live,
        Duration::from_millis(server.call_timeout_ms),
    ));
    Ok((handle, tools))
}

impl Connection {
    fn failure(&self, reason: &'static str) -> Failure {
        Failure {
            reason,
            request_id: self.pending.as_ref().map(|pending| pending.id),
            possible_effect: self
                .pending
                .as_ref()
                .is_some_and(|pending| pending.effect && pending.attempted),
        }
    }

    async fn discover(
        &mut self,
        deadline: Instant,
        cancel: &mut watch::Receiver<bool>,
    ) -> Result<Vec<RemoteTool>, Failure> {
        let initialized = self
            .request(
                "initialize",
                json!({"protocolVersion":VERSION,"capabilities":{},
            "clientInfo":{"name":"ox-runtime","version":env!("OPENCLIS_CARD_VERSION")}}),
                deadline,
                cancel,
            )
            .await?;
        initialized
            .value
            .map_err(|_| self.failure("initialize_rejected"))?;
        let mut stop = self.stop.clone();
        let notification = json!({"jsonrpc":"2.0","method":"notifications/initialized"});
        let initialized = tokio::select! {
            biased;
            _ = cancelled(cancel) => Err("cancelled"),
            _ = cancelled(&mut stop) => Err("cancelled"),
            _ = tokio::time::sleep_until(deadline) => Err("timeout"),
            result = self.write(&notification) => result,
        };
        initialized.map_err(|reason| self.failure(reason))?;
        let mut tools = Vec::new();
        let mut names = HashSet::new();
        let mut cursors = HashSet::new();
        let mut cursor = None;
        let mut bytes = 0;
        loop {
            let params = cursor
                .as_ref()
                .map_or_else(|| json!({}), |cursor| json!({"cursor":cursor}));
            let response = self.request("tools/list", params, deadline, cancel).await?;
            let response = response
                .value
                .map_err(|_| self.failure("tools_list_rejected"))?;
            let entries = response["tools"]
                .as_array()
                .ok_or_else(|| self.failure("invalid_tool_catalog"))?;
            bytes += response.to_string().len();
            if bytes > super::MAX_CATALOG_BYTES {
                return Err(self.failure("tool_catalog_limit"));
            }
            for entry in entries {
                let Some(name) = entry["name"].as_str() else {
                    continue;
                };
                if name.is_empty()
                    || name.len() > 128
                    || name.chars().any(char::is_control)
                    || names.contains(name)
                {
                    continue;
                }
                let description = match entry.get("description") {
                    None => name,
                    Some(Value::String(description)) if description.len() <= 4096 => description,
                    _ => continue,
                };
                let parameters = &entry["inputSchema"];
                if !parameters.is_object()
                    || parameters["type"] != "object"
                    || parameters.to_string().len() > 32 * 1024
                {
                    continue;
                }
                if entry["execution"]["taskSupport"] == "required" {
                    continue;
                }
                names.insert(name.to_owned());
                tools.push(RemoteTool {
                    name: name.to_owned(),
                    description: description.to_owned(),
                    parameters: parameters.clone(),
                });
            }
            cursor = match response.get("nextCursor") {
                None => break,
                Some(Value::String(cursor))
                    if !cursor.is_empty()
                        && cursor.len() <= 1024
                        && cursors.insert(cursor.clone()) =>
                {
                    Some(cursor.clone())
                }
                _ => return Err(self.failure("invalid_or_excessive_catalog_pagination")),
            };
        }
        tools.sort_by(|left, right| left.name.cmp(&right.name));
        let catalog: Vec<_> = tools
            .iter()
            .map(|tool| {
                json!({"name":tool.name,
            "description":tool.description,"inputSchema":tool.parameters})
            })
            .collect();
        self.identity.revision = digest(serde_json::to_string(&catalog).unwrap().as_bytes());
        Ok(tools)
    }

    async fn request(
        &mut self,
        method: &str,
        params: Value,
        deadline: Instant,
        cancel: &mut watch::Receiver<bool>,
    ) -> Result<Reply, Failure> {
        let id = self.next_id;
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| self.failure("request_id_exhausted"))?;
        self.pending = Some(Pending {
            id,
            effect: method == "tools/call",
            attempted: false,
            cancellable: method != "initialize",
        });
        let mut stop = self.stop.clone();
        let request = json!({"jsonrpc":"2.0","id":id,"method":method,"params":params});
        let result = tokio::select! {
            biased;
            _ = cancelled(cancel) => Err("cancelled"),
            _ = cancelled(&mut stop) => Err("cancelled"),
            _ = tokio::time::sleep_until(deadline) => Err("timeout"),
            result = self.exchange(id, request) => result,
        };
        result.map_err(|reason| self.failure(reason))
    }

    async fn exchange(
        &mut self,
        id: u64,
        request: Value,
    ) -> Result<Reply, &'static str> {
        self.pending.as_mut().unwrap().attempted = true;
        self.write(&request).await?;
        loop {
            let value = self.incoming.recv().await.ok_or("connection_lost")??;
            match classify(value)? {
                Message::Response {
                    id: response_id,
                    value,
                } => {
                    if response_id != json!(id) {
                        return Err("unexpected_response_id");
                    }
                    self.pending = None;
                    return Ok(Reply {
                        request_id: id,
                        value,
                    });
                }
                message => self.service(message).await?,
            }
        }
    }

    async fn write(&mut self, value: &Value) -> Result<(), &'static str> {
        let mut bytes = serde_json::to_vec(value).map_err(|_| "encode_failed")?;
        if bytes.len() > MAX_FRAME_BYTES {
            return Err("outbound_frame_limit");
        }
        bytes.push(b'\n');
        let input = self.stdin.as_mut().ok_or("connection_closed")?;
        input
            .write_all(&bytes)
            .await
            .map_err(|_| "connection_lost")?;
        input.flush().await.map_err(|_| "connection_lost")
    }

    async fn service(&mut self, message: Message) -> Result<(), &'static str> {
        match message {
            Message::Notification => Ok(()),
            Message::Request { id, method } => {
                let response = if method == "ping" {
                    json!({"jsonrpc":"2.0","id":id,"result":{}})
                } else {
                    json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Unsupported client method"}})
                };
                tokio::time::timeout(Duration::from_millis(100), self.write(&response))
                    .await
                    .map_err(|_| "server_request_response_timeout")?
            }
            Message::Response { .. } => Ok(()),
        }
    }

    async fn cancel_pending(&mut self) {
        let Some(pending) = self
            .pending
            .as_ref()
            .filter(|pending| pending.cancellable && pending.attempted)
        else {
            return;
        };
        let notification = json!({"jsonrpc":"2.0","method":"notifications/cancelled",
            "params":{"requestId":pending.id,"reason":"OX stopped waiting for this operation"}});
        let _ = tokio::time::timeout(Duration::from_millis(50), self.write(&notification)).await;
    }

    async fn close(&mut self) -> Value {
        drop(self.stdin.take());
        self.reader.0.abort();
        let Some(mut process) = self.process.take() else {
            return Value::Null;
        };
        let _ = tokio::time::timeout(Duration::from_millis(50), process.wait()).await;
        json!(process.terminate().await)
    }

    async fn serve(
        mut self,
        mut jobs: mpsc::Receiver<Job>,
        completion: watch::Sender<Option<Value>>,
        live: Arc<AtomicBool>,
        call_timeout: Duration,
    ) {
        let mut stop = self.stop.clone();
        loop {
            tokio::select! {
                biased;
                _ = cancelled(&mut stop) => break,
                incoming = self.incoming.recv() => {
                    let message = match incoming { Some(Ok(value)) => classify(value), _ => break };
                    if match message { Ok(message) => self.service(message).await, Err(reason) => Err(reason) }.is_err() { break; }
                }
                job = jobs.recv() => {
                    let Some(Job::Call { name, arguments, mut cancel, mut reply }) = job else { break; };
                    if reply.is_closed() { continue; }
                    let deadline = Instant::now() + call_timeout;
                    let result = {
                        let request = self.request("tools/call", json!({"name":name,"arguments":arguments}), deadline, &mut cancel);
                        tokio::pin!(request);
                        tokio::select! {
                            biased;
                            _ = reply.closed() => None,
                            result = &mut request => Some(result),
                        }
                    };
                    let result = result.unwrap_or_else(|| Err(self.failure("caller_closed")));
                    match result {
                        Ok(result) => { let _ = reply.send(Ok(result)); }
                        Err(failure) => {
                            live.store(false, Ordering::Release);
                            self.cancel_pending().await;
                            let termination = self.close().await;
                            let mut details = self.identity.details(failure.request_id,
                                if failure.possible_effect { "uncertain" } else { "not_sent" });
                            details["mcp"]["reason"] = json!(failure.reason);
                            details["mcp"]["cancelled"] = json!(failure.reason == "cancelled" || failure.reason == "caller_closed");
                            details["mcp"]["timedOut"] = json!(failure.reason == "timeout");
                            details["termination"] = termination.clone();
                            let error: Box<dyn std::error::Error + Send + Sync> = if failure.possible_effect {
                                Box::new(Uncertain { details })
                            } else {
                                format!("MCP request was not sent: {}; {}", failure.reason, details).into()
                            };
                            let _ = reply.send(Err(error));
                            let _ = completion.send(Some(termination));
                            return;
                        }
                    }
                }
            }
        }
        live.store(false, Ordering::Release);
        self.cancel_pending().await;
        let receipt = self.close().await;
        let _ = completion.send(Some(receipt));
    }
}

pub(super) async fn cancelled(cancel: &mut watch::Receiver<bool>) {
    loop {
        if *cancel.borrow() {
            return;
        }
        if cancel.changed().await.is_err() {
            return;
        }
    }
}

enum Message {
    Response {
        id: Value,
        value: Result<Value, i64>,
    },
    Request {
        id: Value,
        method: String,
    },
    Notification,
}

fn classify(value: Value) -> Result<Message, &'static str> {
    if !value.is_object() || value["jsonrpc"] != "2.0" {
        return Err("invalid_jsonrpc_message");
    }
    if let Some(method) = value.get("method") {
        let method = method
            .as_str()
            .filter(|method| {
                !method.is_empty() && method.len() <= 128 && !method.chars().any(char::is_control)
            })
            .ok_or("invalid_jsonrpc_method")?;
        if value.get("result").is_some()
            || value.get("error").is_some()
            || value
                .get("params")
                .is_some_and(|params| !params.is_object())
        {
            return Err("invalid_jsonrpc_request");
        }
        return match value.get("id") {
            None => Ok(Message::Notification),
            Some(id) if valid_id(id) => Ok(Message::Request {
                id: id.clone(),
                method: method.to_owned(),
            }),
            _ => Err("invalid_request_id"),
        };
    }
    let id = value
        .get("id")
        .filter(|id| valid_id(id))
        .ok_or("invalid_response_id")?
        .clone();
    match (value.get("result"), value.get("error")) {
        (Some(result), None) => Ok(Message::Response {
            id,
            value: Ok(result.clone()),
        }),
        (None, Some(error)) if error["message"].is_string() => Ok(Message::Response {
            id,
            value: Err(error["code"].as_i64().ok_or("invalid_rpc_error")?),
        }),
        _ => Err("invalid_jsonrpc_response"),
    }
}

fn valid_id(id: &Value) -> bool {
    id.as_i64().is_some()
        || id.as_u64().is_some()
        || id
            .as_str()
            .is_some_and(|id| !id.is_empty() && id.len() <= 128)
}

async fn read_frames(stdout: ChildStdout, frames: mpsc::Sender<Result<Value, &'static str>>) {
    let mut reader = BufReader::new(stdout);
    loop {
        let frame = read_frame(&mut reader).await;
        let failed = frame.is_err();
        if frames.send(frame).await.is_err() || failed {
            return;
        }
    }
}

async fn read_frame(reader: &mut BufReader<ChildStdout>) -> Result<Value, &'static str> {
    let mut frame = Vec::new();
    loop {
        let bytes = reader.fill_buf().await.map_err(|_| "connection_lost")?;
        if bytes.is_empty() {
            return Err(if frame.is_empty() {
                "connection_lost"
            } else {
                "truncated_frame"
            });
        }
        let newline = bytes.iter().position(|byte| *byte == b'\n');
        let take = newline.unwrap_or(bytes.len());
        if frame.len() + take > MAX_FRAME_BYTES {
            return Err("inbound_frame_limit");
        }
        frame.extend_from_slice(&bytes[..take]);
        reader.consume(take + usize::from(newline.is_some()));
        if newline.is_some() {
            return serde_json::from_slice(&frame).map_err(|_| "invalid_json");
        }
    }
}
