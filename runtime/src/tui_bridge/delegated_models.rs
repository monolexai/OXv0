use crate::{agent::types::{EngineCommand, Query}, Result};
use super::control::DelegatedLease;
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{io::AsyncWriteExt, net::UnixStream, sync::{mpsc, oneshot, Mutex}};

#[derive(Clone)]
pub(crate) struct Grant {
    lease: DelegatedLease,
    pub(crate) expected: Value,
    pub(crate) publication: std::path::PathBuf,
    pub(crate) epoch:u64,
    operations: Arc<Mutex<BTreeMap<String, (Value, Value)>>>,
    jobs: Arc<std::sync::atomic::AtomicUsize>,
    pub(crate) revoked_at: Option<std::time::Instant>,
}
struct Job(Arc<std::sync::atomic::AtomicUsize>);
impl Job {
    fn start(jobs: &Arc<std::sync::atomic::AtomicUsize>) -> Self {
        jobs.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self(jobs.clone())
    }
}
impl Drop for Job { fn drop(&mut self) { self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel); } }
impl Grant {
    pub(crate) fn new(lease: DelegatedLease, expected: Value, publication: std::path::PathBuf, epoch:u64) -> Self {
        Self { lease, expected, publication, epoch, operations: Arc::new(Mutex::new(BTreeMap::new())),
            jobs: Arc::new(std::sync::atomic::AtomicUsize::new(0)), revoked_at: None }
    }
    pub(crate) fn outstanding(&self) -> usize { self.jobs.load(std::sync::atomic::Ordering::Acquire) }
    pub(crate) fn unresolved(&self) -> bool {
        self.operations.try_lock().map_or(true, |records| records.values()
            .any(|(_, receipt)| receipt["phase"] != "settled"))
    }
    async fn snapshot(&self, commands: &mpsc::Sender<EngineCommand>) -> Result<Value> {
        let lease=self.lease.current().ok_or("delegation_revoked")?;
        let (reply, answer)=oneshot::channel();
        lease.admit(commands,EngineCommand::Inspect {query:Query::ModelControl,reply}).await?;
        let value=tokio::time::timeout(Duration::from_secs(5),answer).await??;
        if self.lease.current().is_none() || value["sessionId"]!=self.expected["sessionId"]
            || value["sessionGeneration"]!=self.expected["sessionGeneration"] {return Err("delegation_source_changed".into());}
        Ok(value)
    }

    async fn record(&self, id: &str, receipt: Value) -> Value {
        let mut records = self.operations.lock().await;
        if let Some((_, saved)) = records.get_mut(id) {
            if saved["phase"] != "settled" {
                *saved = receipt;
            }
            return saved.clone();
        }
        receipt
    }

    fn refused(&self, id: &str, reason: &str) -> Value {
        json!({"operationId":id,"sessionId":self.expected["sessionId"],"phase":"settled",
            "outcome":"refused","reason":reason})
    }

    async fn query(&self, id: &str, commands: &mpsc::Sender<EngineCommand>) -> Result<Value> {
        let receipt = self.operations.lock().await.get(id).map(|(_,receipt)| receipt.clone())
            .ok_or("delegation_original_unavailable")?;
        if receipt["evidence"] != "nativeAccepted" || receipt["phase"] == "settled" {
            return Ok(receipt);
        }
        let Ok(observed) = self.snapshot(commands).await else { return Ok(receipt); };
        let Some(confirmed) = confirm_model_receipt(&receipt, observed) else { return Ok(receipt); };
        Ok(self.record(id, confirmed).await)
    }

    async fn review(&self, request: &Value, commands: &mpsc::Sender<EngineCommand>)
        -> Result<(Value, String, String)> {
        let before = self.snapshot(commands).await?;
        if ["sessionId", "sessionGeneration"].iter().any(|field| request["expected"][*field] != before[*field]) {
            return Err("delegation_review_changed".into());
        }
        let provider = request["provider"].as_str().filter(|value| !value.is_empty() && value.len() <= 512)
            .ok_or("delegation_provider_invalid")?.to_owned();
        let model = request["modelId"].as_str().filter(|value| !value.is_empty() && value.len() <= 512)
            .ok_or("delegation_model_invalid")?.to_owned();
        Ok((before, provider, model))
    }

    async fn request(&self, request: Value, commands: mpsc::Sender<EngineCommand>) -> Result<Value> {
        let kind=request["action"].as_str().ok_or("delegation_action_required")?;
        if kind=="snapshot" {return self.snapshot(&commands).await;}
        let id=request["operationId"].as_str().filter(|id|!id.is_empty()&&id.len()<=128).ok_or("delegation_operation_invalid")?.to_owned();
        if kind=="operation" {
            return self.query(&id, &commands).await;
        }
        if kind!="setModel" {return Err("delegation_action_unavailable".into());}
        let mut intent=request.clone();intent.as_object_mut().unwrap().remove("token");
        let pending=json!({"operationId":id,"sessionId":self.expected["sessionId"],"phase":"pending"});
        {
            let mut records=self.operations.lock().await;
            if let Some((original,receipt))=records.get(&id) {
                if original!=&intent{return Err("delegation_original_conflict".into());}return Ok(receipt.clone());
            }
            records.insert(id.clone(),(intent,pending.clone()));
        }
        let original=self.clone();
        let job=Job::start(&self.jobs);
        tokio::spawn(async move {
            let _job = job;
            let Ok((before, provider, model)) = original.review(&request, &commands).await else {
                original.record(&id, original.refused(&id, "native_review_unavailable")).await;
                return;
            };
            let Some(lease) = original.lease.current() else {
                original.record(&id, original.refused(&id, "original_controller_unavailable")).await;
                return;
            };
            let (reply, mut answer) = oneshot::channel();
            let command = EngineCommand::Settings { change: crate::agent::settings::Change::DelegatedModel {
                expected: before, provider: provider.clone(), id: model.clone(),
            }, persist: false, reply };
            if lease.admit(&commands, command).await.is_err() {
                original.record(&id, original.refused(&id, "native_admission_refused")).await;
                return;
            }
            let answer = match tokio::time::timeout(Duration::from_secs(30), &mut answer).await {
                Ok(answer) => answer,
                Err(_) => {
                    original.record(&id, json!({"operationId":id,"sessionId":original.expected["sessionId"],
                        "phase":"indeterminate","outcome":null})).await;
                    answer.await
                }
            };
            match answer {
                Ok(Ok(result)) if result["delegationStatus"] == "refused" => {
                    original.record(&id, original.refused(&id, "native_model_refused")).await;
                }
                Ok(Ok(result)) if result["delegationStatus"] == "accepted" => {
                    original.record(&id, json!({"operationId":id,"sessionId":original.expected["sessionId"],
                        "phase":"indeterminate","evidence":"nativeAccepted","sessionGeneration":original.expected["sessionGeneration"],
                        "source":original.expected["source"],"modelControlRevision":result["modelControlRevision"],
                        "pending":result["pending"],"provider":provider,"modelId":model})).await;
                    let _ = original.query(&id, &commands).await;
                }
                _ => {
                    original.record(&id, json!({"operationId":id,"sessionId":original.expected["sessionId"],
                        "phase":"indeterminate","outcome":null})).await;
                }
            }
        });
        Ok(pending)
    }
}

fn confirm_model_receipt(receipt: &Value, observed: Value) -> Option<Value> {
    if receipt["pending"] != true && (!receipt["modelControlRevision"]["leaf"].is_string()
            || !receipt["modelControlRevision"]["bytes"].is_u64()
            || receipt["modelControlRevision"] != observed["modelControlRevision"])
        || ["source", "sessionId", "sessionGeneration"].iter()
            .any(|field| receipt[*field] != observed[*field])
        || receipt["provider"] != observed["model"]["provider"]
        || receipt["modelId"] != observed["model"]["id"]
    {
        return None;
    }
    let mut confirmed = receipt.clone();
    confirmed["phase"] = json!("settled");
    confirmed["outcome"] = json!("succeeded");
    confirmed["readback"] = observed;
    Some(confirmed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn original_model_readback_requires_the_native_journal_head() {
        let original = json!({"sessionId":"s","sessionGeneration":1,"source":{"header":"source"},
            "modelControlRevision":{"leaf":"original","bytes":1024},"provider":"test","modelId":"fixed"});
        let mut getter = json!({"sessionId":"s","sessionGeneration":1,"source":{"header":"source"},
            "modelControlRevision":{"leaf":"newer","bytes":1024},"model":{"provider":"test","id":"fixed"}});
        assert!(confirm_model_receipt(&original, getter.clone()).is_none());
        getter["modelControlRevision"]["leaf"] = json!("original");
        assert_eq!(confirm_model_receipt(&original, getter).unwrap()["outcome"], "succeeded");
    }
}

pub(crate) async fn serve(mut stream:UnixStream, request:Value, grant:Grant, commands:mpsc::Sender<EngineCommand>) {
    let result=grant.request(request,commands).await;
    let response=match result {Ok(data)=>json!({"type":"delegated_models","success":true,"data":data}),
        Err(_)=>json!({"type":"delegated_models","success":false,"error":"delegation_refused_or_original_unknown"})};
    if let Ok(mut bytes)=serde_json::to_vec(&response) {
        if bytes.len()<=256*1024 {bytes.push(b'\n');let _=tokio::time::timeout(Duration::from_secs(5),stream.write_all(&bytes)).await;}
    }
}


pub(crate) fn process_identity(pid:u32)->Result<(u32,String)> {
    let observed=crate::control::process::sample(pid)?.filter(|process|process.running).ok_or("delegation_process_unavailable")?;
    #[cfg(target_os="macos")] let prefix="macos-proc-start:v1:";
    #[cfg(target_os="linux")] let prefix="linux-starttime:";
    #[cfg(not(any(target_os="macos",target_os="linux")))] let prefix="unsupported:";
    Ok((pid,format!("{prefix}{}",observed.start_id)))
}
pub(crate) fn peer_process(stream:&UnixStream)->Result<(u32,String)> {
    #[cfg(target_os="macos")]
    let pid={use std::os::fd::AsRawFd;
        let mut pid:libc::pid_t=0;let mut length=std::mem::size_of_val(&pid) as libc::socklen_t;
        if unsafe{libc::getsockopt(stream.as_raw_fd(),0,2,&mut pid as *mut _ as *mut libc::c_void,&mut length)}!=0||pid<=0{return Err("delegation_peer_unavailable".into());}pid as u32
    };
    #[cfg(not(target_os="macos"))]
    let pid=stream.peer_cred()?.pid().filter(|pid|*pid>0).ok_or("delegation_peer_unavailable")? as u32;
    process_identity(pid)
}

pub(crate) fn source_proof(file:&std::fs::File,path:&std::path::Path,cwd:&std::path::Path,session:&str)->Result<Value> {
    use std::os::unix::fs::{FileExt,MetadataExt};
    use sha2::{Digest,Sha256};
    let path=path.canonicalize()?;let cwd=cwd.canonicalize()?;
    let held=file.metadata()?;
    let mut bytes=vec![0;65536];let count=file.read_at(&mut bytes,0)?;bytes.truncate(count);
    let end=bytes.iter().enumerate().filter(|(_,b)|**b==b'\n').nth(1).map(|(i,_)|i+1).ok_or("delegation_native_header_unavailable")?;
    bytes.truncate(end);
    let mut state=ox_protocol::canonical::journal::State::default();
    for line in bytes.split_inclusive(|b|*b==b'\n') {
        let record=ox_protocol::canonical::journal::Record::from_line(line)?;
        state.apply(&record);
    }
    let header=state.state.get("session").ok_or("delegation_native_header_unavailable")?;
    if state.runtime!=Some(ox_protocol::canonical::types::Runtime::Ox)||state.session_id.as_deref()!=Some(session)
        ||header["id"].as_str()!=Some(session)||header["cwd"].as_str().is_none_or(|value|std::path::Path::new(value).canonicalize().ok().as_ref()!=Some(&cwd)) {
        return Err("delegation_native_header_changed".into());
    }
    let mut ancestors=Vec::new();
    for ancestor in path.ancestors().skip(1) {
        let meta=std::fs::symlink_metadata(ancestor)?;
        ancestors.push(json!({"path":ancestor,"object":format!("{}:{}",meta.dev(),meta.ino())}));
    }
    let mut cwd_ancestors=Vec::new();
    for ancestor in cwd.ancestors() {
        let meta=std::fs::symlink_metadata(ancestor)?;
        cwd_ancestors.push(json!({"path":ancestor,"object":format!("{}:{}",meta.dev(),meta.ino())}));
    }
    Ok(json!({"schema":"ox.native-model-source.v1","sessionId":session,"sessionFile":path,"cwd":cwd,
        "fileObject":format!("{}:{}",held.dev(),held.ino()),"headerDigest":format!("{:x}",Sha256::digest(&bytes)),"ancestors":ancestors,"cwdAncestors":cwd_ancestors}))
}

