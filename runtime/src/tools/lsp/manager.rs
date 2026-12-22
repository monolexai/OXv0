use super::{connection::Connection, ServerConfig};
use crate::tools::process_group::TerminationReceipt;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::{Path, PathBuf}, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::time::Instant;

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    pub server: String,
    pub operation_id: String,
    pub epoch: String,
    pub phase: String,
    pub finished: bool,
    pub reason: Option<String>,
    pub termination: Option<TerminationReceipt>,
}

struct Job { uri: String, language: String, text: Arc<str>, reply: oneshot::Sender<Result<Value, String>> }
struct Handle {
    config: ServerConfig, root: PathBuf, sender: mpsc::Sender<Job>, stop: watch::Sender<bool>, status: watch::Receiver<Status>,
}
impl Drop for Handle { fn drop(&mut self) { let _ = self.stop.send(true); } }
struct Start { digest: Vec<u8>, status: watch::Receiver<Status>, automatic: bool }

pub struct Submitted {
    pub server: String,
    pub epoch: String,
    pub receiver: oneshot::Receiver<Result<Value, String>>,
}

#[derive(Default)]
pub struct Manager { servers: BTreeMap<String, Handle>, starts: BTreeMap<String, Start> }

fn observed(receiver: &watch::Receiver<Status>) -> Status {
    let mut status = receiver.borrow().clone();
    if !status.finished && receiver.has_changed().is_err() {
        status.phase = "owner_unavailable".into(); status.reason = Some("language-server owner exited without a cleanup receipt".into());
    }
    status
}

fn retired(status: &Status) -> bool {
    status.finished && status.termination.as_ref().is_none_or(|receipt| receipt.reaped && !receipt.custody_uncertain)
}

impl Manager {
    pub fn start(&mut self, operation: &str, config: ServerConfig, root: &Path) -> Result<Status, String> {
        self.start_with(operation, config, root, false)
    }

    pub fn start_automatic(&mut self, operation: &str, config: ServerConfig, root: &Path) -> Result<Status, String> {
        self.start_with(operation, config, root, true)
    }

    fn start_with(&mut self, operation: &str, config: ServerConfig, root: &Path, automatic: bool) -> Result<Status, String> {
        let root = std::fs::canonicalize(root).map_err(|_| "language-server workspace unavailable")?;
        if !root.is_dir() { return Err("language-server workspace must be a directory".into()); }
        let bytes = serde_json::to_vec(&(&config, &root)).map_err(|_| "language-server start cannot be encoded")?;
        let digest = Sha256::digest(bytes).to_vec();
        if let Some(start) = self.starts.get(operation) {
            if start.digest != digest { return Err("language-server operation id conflicts with its original request".into()); }
            return Ok(observed(&start.status));
        }
        if self.starts.len() >= 64 {
            if let Some(id) = self.starts.iter().find(|(_, start)| start.automatic && retired(&observed(&start.status)))
                .map(|(id, _)| id.clone()) { self.starts.remove(&id); }
        }
        if crate::tools::sandbox::Policy::from_env().map_err(|error| error.to_string())? != crate::tools::sandbox::Policy::Off {
            return Err("language-server processes are not admitted by the selected restricted execution policy".into());
        }
        if let Some(server) = self.servers.get(&config.id).filter(|server| !retired(&observed(&server.status))) {
            return Ok(observed(&server.status));
        }
        if self.servers.values().any(|server| !retired(&observed(&server.status)) && server.root == root
            && server.config.id != config.id && server.config.extensions.iter().any(|old|
                config.extensions.iter().any(|new| old.eq_ignore_ascii_case(new)))) {
            return Err("language-server extension selection is ambiguous".into());
        }
        let root_uri = reqwest::Url::from_directory_path(&root).map_err(|_| "language-server workspace URI unavailable")?.to_string();
        let status = Status { server: config.id.clone(), operation_id: operation.into(), epoch: uuid::Uuid::new_v4().to_string(),
            phase: "starting".into(), finished: false, reason: None, termination: None };
        let (publication, receiver) = watch::channel(status.clone());
        let (sender, incoming) = mpsc::channel(4); let (stop, stopped) = watch::channel(false);
        tokio::spawn(own_server(config.clone(), root.clone(), root_uri, incoming, stopped, publication));
        self.starts.insert(operation.into(), Start { digest, status: receiver.clone(), automatic });
        self.servers.insert(config.id.clone(), Handle { config, root, sender, stop, status: receiver });
        Ok(status)
    }

    pub fn statuses(&self) -> Vec<Status> { self.servers.values().map(|server| {
        let mut status = observed(&server.status);
        if *server.stop.borrow() && !status.finished { status.phase = "stopping".into(); }
        status
    }).collect() }
    pub fn request_shutdown(&self) { for server in self.servers.values() { let _ = server.stop.send(true); } }
    pub fn operation(&self, operation: &str) -> Option<Status> { self.starts.get(operation).map(|start| observed(&start.status)) }
    pub fn stop(&self, id: &str, epoch: &str) -> Result<Status, String> {
        let server = self.servers.get(id).ok_or("language-server id is not owned")?;
        let mut status = observed(&server.status);
        if status.epoch != epoch { return Err("stale language-server epoch".into()); }
        if !status.finished { let _ = server.stop.send(true); status.phase = "stopping".into(); }
        Ok(status)
    }
    pub fn epoch_current(&self, id: &str, epoch: &str) -> bool {
        self.servers.get(id).is_some_and(|server| {
            let status = observed(&server.status);
            status.epoch == epoch && status.phase == "warm" && !*server.stop.borrow()
        })
    }
    pub fn epoch_owned(&self, id: &str, epoch: &str) -> bool {
        self.servers.get(id).is_some_and(|server|
            observed(&server.status).epoch == epoch && !*server.stop.borrow())
    }
    pub fn owns_path(&self, path: &Path) -> bool {
        let Some(extension) = path.extension().and_then(|value| value.to_str()) else { return false; };
        self.servers.values().any(|server| path.starts_with(&server.root)
            && server.config.extensions.iter().any(|value| value.eq_ignore_ascii_case(extension)))
    }
    pub fn submit(&self, path: &Path, text: Arc<str>) -> Result<Submitted, String> {
        self.submit_owned(path, text, false)
    }
    pub fn submit_after_start(&self, path: &Path, text: Arc<str>) -> Result<Submitted, String> {
        self.submit_owned(path, text, true)
    }
    fn submit_owned(&self, path: &Path, text: Arc<str>, allow_starting: bool) -> Result<Submitted, String> {
        if text.len() > super::connection::MAX_DOCUMENT { return Err("document exceeds language-server diagnostic bound".into()); }
        let path = std::fs::canonicalize(path).map_err(|_| "edited diagnostic path unavailable")?;
        let extension = path.extension().and_then(|value| value.to_str()).ok_or("no language server for this file type")?;
        let mut servers = self.servers.values().filter(|server| path.starts_with(&server.root)
            && server.config.extensions.iter().any(|value| value.eq_ignore_ascii_case(extension))
            && (observed(&server.status).phase == "warm" || (allow_starting && observed(&server.status).phase == "starting"))
            && !*server.stop.borrow());
        let server = servers.next().ok_or("language server is cold or unconfigured")?;
        if servers.next().is_some() { return Err("language-server workspace selection is ambiguous".into()); }
        let status = observed(&server.status);
        let uri = reqwest::Url::from_file_path(&path).map_err(|_| "edited diagnostic URI unavailable")?.to_string();
        let (reply, receiver) = oneshot::channel();
        let language = super::discovery::document_language(&server.config, extension);
        server.sender.try_send(Job { uri, language, text, reply })
            .map_err(|_| "language-server diagnostic queue is busy or closed")?;
        Ok(Submitted { server: status.server, epoch: status.epoch, receiver })
    }
    pub async fn shutdown(&mut self) -> Vec<Status> {
        self.request_shutdown();
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut result = Vec::new();
        for server in self.servers.values() {
            let mut status = server.status.clone();
            while !observed(&status).finished {
                if !matches!(tokio::time::timeout_at(deadline, status.changed()).await, Ok(Ok(()))) { break; }
            }
            result.push(observed(&status));
        }
        result
    }
}

async fn own_server(config: ServerConfig, root: PathBuf, root_uri: String, mut jobs: mpsc::Receiver<Job>,
    mut stop: watch::Receiver<bool>, publication: watch::Sender<Status>) {
    let mut status = publication.borrow().clone();
    if *stop.borrow() || stop.has_changed().is_err() {
        status.phase = "stopped".into(); status.finished = true; publication.send_replace(status); return;
    }
    let mut connection = match Connection::spawn(&config, &root) {
        Ok(connection) => connection,
        Err(_) => { status.phase = "failed".into(); status.reason = Some("could not start configured language server".into());
            status.finished = true; publication.send_replace(status); return; }
    };
    let initialized = connection.initialize(&root_uri, &mut stop).await;
    let mut failure = initialized.err().map(|failure| failure.reason.to_owned());
    let mut graceful = failure.is_none();
    if failure.is_none() {
        status.phase = "warm".into(); publication.send_replace(status.clone());
        loop {
            enum Wake { Stop, Job(Option<Job>), Message(Option<Result<Value, super::connection::Failure>>) }
            let wake = tokio::select! {
                _ = stop.changed() => Wake::Stop,
                job = jobs.recv() => Wake::Job(job),
                message = connection.incoming.recv() => Wake::Message(message),
            };
            match wake {
                Wake::Stop | Wake::Job(None) => break,
                Wake::Message(Some(Ok(message))) => {
                    if let Err(error) = connection.route(&message, &mut stop, Instant::now() + Duration::from_millis(500)).await {
                        failure = Some(error.reason.into()); graceful = false; break;
                    }
                }
                Wake::Message(_) => { failure = Some("language-server reader closed".into()); graceful = false; break; }
                Wake::Job(Some(job)) => {
                    let outcome = connection.diagnose(&job.uri, &job.language, &job.text, &mut stop).await;
                    let fatal = outcome.as_ref().err().filter(|failure| failure.fatal).map(|failure| failure.reason.to_owned());
                    let _ = job.reply.send(outcome.map_err(|failure| failure.reason.to_owned()));
                    if let Some(reason) = fatal { failure = Some(reason); graceful = false; break; }
                }
            }
            if *stop.borrow() || stop.has_changed().is_err() { break; }
        }
    }
    status.phase = "stopping".into(); status.reason = failure.clone(); publication.send_replace(status.clone());
    let receipt = connection.shutdown(graceful).await;
    status.phase = if receipt.custody_uncertain || !receipt.reaped { "cleanup_uncertain" }
        else if failure.is_some() && !*stop.borrow() { "failed" } else { "stopped" }.into();
    status.reason = failure; status.termination = Some(receipt); status.finished = true;
    publication.send_replace(status);
}

