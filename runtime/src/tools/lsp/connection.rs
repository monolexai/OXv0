use super::{config::ServerConfig, framing};
use crate::tools::process_group::{TerminationReceipt, ToolProcess};
use serde_json::{json, Value};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::io::BufReader;
use tokio::process::{ChildStdin, Command};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

pub(super) const MAX_DOCUMENT: usize = 256 * 1024;
const REQUEST_TIME: Duration = Duration::from_secs(5);

#[derive(Clone, Debug)]
pub(super) struct Failure { pub reason: &'static str, pub fatal: bool }
type Result<T> = std::result::Result<T, Failure>;
fn fatal(reason: &'static str) -> Failure { Failure { reason, fatal: true } }
fn report(reason: &'static str) -> Failure { Failure { reason, fatal: false } }

enum Mode { Pull(Option<String>), Publish }
struct Document { uri: String, version: i32 }
struct Cache { uri: String, result_id: String, items: Vec<Value> }

pub(super) struct Connection {
    process: Option<ToolProcess>,
    input: Option<ChildStdin>,
    pub(super) incoming: mpsc::Receiver<Result<Value>>,
    reader: tokio::task::JoinHandle<()>,
    next_id: u64,
    version: i32,
    mode: Option<Mode>,
    document: Option<Document>,
    published: Option<Vec<Value>>,
    cache: Option<Cache>,
}

impl Drop for Connection { fn drop(&mut self) { self.reader.abort(); } }

impl Connection {
    pub(super) fn spawn(config: &ServerConfig, root: &Path) -> crate::Result<Self> {
        let mut command = Command::new(&config.program);
        command.args(&config.args).current_dir(root).env_clear()
            .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::null());
        for name in ["PATH", "HOME", "USERPROFILE", "SystemRoot", "WINDIR", "TMP", "TEMP", "TMPDIR",
            "LANG", "LC_ALL", "RUSTUP_HOME", "CARGO_HOME", "GOPATH", "GOROOT", "JAVA_HOME", "DOTNET_ROOT", "VIRTUAL_ENV"] {
            if let Some(value) = std::env::var_os(name) { command.env(name, value); }
        }
        command.envs(&config.environment).env_remove("BASH_ENV").env_remove("ENV");
        let mut process = ToolProcess::spawn(&mut command)?;
        let input = process.take_stdin().ok_or("language-server stdin unavailable")?;
        let output = process.take_stdout().ok_or("language-server stdout unavailable")?;
        let (sender, incoming) = mpsc::channel(8);
        let reader = tokio::spawn(async move {
            let mut output = BufReader::new(output);
            loop {
                let message = framing::read(&mut output).await.map_err(|_| fatal("language-server framing or EOF failure"));
                let failed = message.is_err();
                if sender.send(message).await.is_err() || failed { break; }
            }
        });
        Ok(Self { process: Some(process), input: Some(input), incoming, reader, next_id: 1, version: 0,
            mode: None, document: None, published: None, cache: None })
    }

    async fn send(&mut self, message: Value, stop: &mut watch::Receiver<bool>, deadline: Instant) -> Result<()> {
        if *stop.borrow() || stop.has_changed().is_err() { return Err(fatal("language-server operation cancelled")); }
        let input = self.input.as_mut().ok_or_else(|| fatal("language-server input closed"))?;
        tokio::select! {
            _ = stop.changed() => Err(fatal("language-server operation cancelled")),
            result = tokio::time::timeout_at(deadline, framing::write(input, &message)) => match result {
                Ok(Ok(())) => Ok(()), _ => Err(fatal("language-server write failed or timed out")),
            }
        }
    }

    async fn next(&mut self, stop: &mut watch::Receiver<bool>, deadline: Instant) -> Result<Value> {
        if *stop.borrow() || stop.has_changed().is_err() { return Err(fatal("language-server operation cancelled")); }
        tokio::select! {
            _ = stop.changed() => Err(fatal("language-server operation cancelled")),
            result = tokio::time::timeout_at(deadline, self.incoming.recv()) => match result {
                Ok(Some(message)) => message, _ => Err(fatal("language-server response closed or timed out")),
            }
        }
    }

    pub(super) async fn route(&mut self, message: &Value, stop: &mut watch::Receiver<bool>, deadline: Instant) -> Result<()> {
        if message["method"] == "textDocument/publishDiagnostics" {
            if let Some(document) = &self.document {
                if message["params"]["uri"] == document.uri && message["params"]["version"].as_i64() == Some(i64::from(document.version)) {
                    self.published = Some(items(&message["params"]["diagnostics"])
                        .map_err(|_| fatal("malformed versioned diagnostic publication"))?);
                }
            }
        } else if message["method"].is_string() && !message["id"].is_null() {
            let id = &message["id"];
            if !(id.as_u64().is_some_and(|id| id <= 9_007_199_254_740_991)
                || id.as_str().is_some_and(|id| !id.is_empty() && id.len() <= 256)) { return Err(fatal("invalid language-server request id")); }
            self.send(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not supported"}}), stop, deadline).await?;
        }
        Ok(())
    }

    async fn request(&mut self, method: &str, params: Value, stop: &mut watch::Receiver<bool>, deadline: Instant) -> Result<Value> {
        let id = self.next_id;
        self.next_id = self.next_id.checked_add(1).filter(|id| *id <= 9_007_199_254_740_991)
            .ok_or_else(|| fatal("language-server request identity exhausted"))?;
        self.send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}), stop, deadline).await?;
        for _ in 0..256 {
            let message = self.next(stop, deadline).await?;
            if message["id"].as_u64() == Some(id) && !message["method"].is_string() {
                if message.get("error").is_some() { return Err(report("language-server request returned an error")); }
                return message.get("result").cloned().ok_or_else(|| fatal("language-server response has no result"));
            }
            self.route(&message, stop, deadline).await?;
        }
        Err(fatal("language-server response message budget exhausted"))
    }

    pub(super) async fn initialize(&mut self, root_uri: &str, stop: &mut watch::Receiver<bool>) -> Result<()> {
        let deadline = Instant::now() + REQUEST_TIME;
        let result = self.request("initialize", json!({"processId":std::process::id(),
            "clientInfo":{"name":"OX","version":env!("OPENCLIS_CARD_VERSION")},"rootUri":root_uri,
            "workspaceFolders":[{"uri":root_uri,"name":"workspace"}],
            "capabilities":{"workspace":{"applyEdit":false},"textDocument":{
                "diagnostic":{"dynamicRegistration":false,"relatedDocumentSupport":false},
                "publishDiagnostics":{"versionSupport":true},"synchronization":{"dynamicRegistration":false}}}}), stop, deadline).await?;
        let capabilities = &result["capabilities"];
        let sync = &capabilities["textDocumentSync"];
        let change = sync.as_i64().or_else(|| sync["change"].as_i64());
        if !matches!(change, Some(1 | 2)) || sync.is_object() && sync["openClose"] != true {
            return Err(report("language server does not support owned document synchronization"));
        }
        if let Some(encoding) = capabilities["positionEncoding"].as_str() {
            if encoding != "utf-16" { return Err(report("language server selected an unsupported position encoding")); }
        }
        self.mode = Some(if capabilities["diagnosticProvider"].is_object() {
            let identifier = capabilities["diagnosticProvider"]["identifier"].as_str().map(str::to_owned);
            if identifier.as_ref().is_some_and(|id| id.len() > 256) { return Err(fatal("language-server diagnostic identifier exceeds its bound")); }
            Mode::Pull(identifier)
        } else { Mode::Publish });
        self.send(json!({"jsonrpc":"2.0","method":"initialized","params":{}}), stop, deadline).await
    }

    pub(super) async fn diagnose(&mut self, uri: &str, language: &str, text: &str, stop: &mut watch::Receiver<bool>) -> Result<Value> {
        if text.len() > MAX_DOCUMENT { return Err(report("document exceeds diagnostic synchronization bound")); }
        if self.mode.is_none() { return Err(report("language server is not initialized")); }
        let deadline = Instant::now() + REQUEST_TIME;
        self.version = self.version.checked_add(1).ok_or_else(|| fatal("language-server document version exhausted"))?;
        self.published = None;
        if self.document.as_ref().is_some_and(|document| document.uri != uri) {
            let previous = self.document.take().unwrap(); self.cache = None;
            self.send(json!({"jsonrpc":"2.0","method":"textDocument/didClose","params":{"textDocument":{"uri":previous.uri}}}), stop, deadline).await?;
        }
        let opened = self.document.is_some();
        self.document = Some(Document { uri: uri.into(), version: self.version });
        if opened {
            self.send(json!({"jsonrpc":"2.0","method":"textDocument/didChange","params":{
                "textDocument":{"uri":uri,"version":self.version},"contentChanges":[{"text":text}]}}), stop, deadline).await?;
        } else {
            self.send(json!({"jsonrpc":"2.0","method":"textDocument/didOpen","params":{
                "textDocument":{"uri":uri,"languageId":language,"version":self.version,"text":text}}}), stop, deadline).await?;
        }
        if let Some(Mode::Pull(identifier)) = &self.mode {
            let mut params = json!({"textDocument":{"uri":uri}});
            if let Some(identifier) = identifier { params["identifier"] = json!(identifier); }
            let previous = self.cache.as_ref().filter(|cache| cache.uri == uri).map(|cache| cache.result_id.clone());
            if let Some(id) = &previous { params["previousResultId"] = json!(id); }
            let value = self.request("textDocument/diagnostic", params, stop, deadline).await?;
            let result_id = value["resultId"].as_str().map(str::to_owned);
            if result_id.as_ref().is_some_and(|id| id.len() > 256) { return Err(report("diagnostic result id exceeds its bound")); }
            let diagnostics = match value["kind"].as_str() {
                Some("full") => items(&value["items"])?,
                Some("unchanged") => {
                    if result_id.is_none() || previous.is_none() { return Err(report("unchanged diagnostic report has no matching cache")); }
                    self.cache.as_ref().filter(|cache| Some(&cache.result_id) == previous.as_ref() && cache.uri == uri)
                        .ok_or_else(|| report("unchanged diagnostic report has no matching cache"))?.items.clone()
                }
                _ => return Err(report("language server returned an unsupported diagnostic report")),
            };
            self.cache = result_id.map(|result_id| Cache { uri: uri.into(), result_id, items: diagnostics.clone() });
            return Ok(json!({"uri":uri,"version":self.version,"items":diagnostics,"source":"pull"}));
        }
        for _ in 0..256 {
            if let Some(items) = self.published.take() { return Ok(json!({"uri":uri,"version":self.version,"items":items,"source":"versioned-publish"})); }
            let message = self.next(stop, deadline).await?; self.route(&message, stop, deadline).await?;
        }
        Err(fatal("language-server diagnostic message budget exhausted"))
    }

    pub(super) async fn shutdown(mut self, graceful: bool) -> TerminationReceipt {
        if graceful && self.mode.is_some() {
            let (_owner, mut stop) = watch::channel(false);
            let deadline = Instant::now() + Duration::from_millis(200);
            let _ = self.request("shutdown", Value::Null, &mut stop, deadline).await;
            let _ = self.send(json!({"jsonrpc":"2.0","method":"exit"}), &mut stop,
                Instant::now() + Duration::from_millis(100)).await;
        }
        self.reader.abort(); let _ = (&mut self.reader).await;
        self.input.take();
        self.process.take().expect("owned language-server process").terminate().await
    }
}

fn items(value: &Value) -> Result<Vec<Value>> {
    let items = value.as_array().ok_or_else(|| report("diagnostic report has no item array"))?;
    if serde_json::to_vec(items).map_err(|_| report("invalid diagnostic item encoding"))?.len() > 512 * 1024 {
        return Err(report("diagnostic report exceeds its item or byte bound"));
    }
    Ok(items.iter().filter(|item| item.is_object() && item["message"].as_str().is_some_and(|message| message.len() <= 4096)
        && item["range"].is_object()).cloned().collect())
}
