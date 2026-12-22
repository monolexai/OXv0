use super::delivery;
use crate::{agent::types::EngineCommand, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{collections::BTreeSet, sync::{Arc, Mutex}, time::{Duration, Instant}};
use tokio::sync::mpsc;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Fence { pub connection_id: String, pub epoch: u64 }

struct Owner { fence: Fence, output: delivery::Sender, #[cfg(unix)] peer: Option<(u32,String)>, shown: Option<bool> }
struct Offer { target: String, until: Instant }
#[derive(Default)]
struct State {
    #[cfg(unix)] socket: Option<std::path::PathBuf>,
    #[cfg(unix)] grants: std::collections::BTreeMap<String, super::delegated_models::Grant>,
    epoch: u64, owner: Option<Owner>, offer: Option<Offer>, pending: BTreeSet<String> }

#[derive(Clone, Default)]
pub(crate) struct Controller(Arc<Mutex<State>>);
#[derive(Clone)]
pub(crate) struct Lease { controller: Controller, pub(crate) fence: Fence }

impl Controller {

    #[cfg(unix)]
    pub(crate) fn set_socket(&self, path: std::path::PathBuf) { self.0.lock().unwrap_or_else(|e|e.into_inner()).socket=Some(path); }
    #[cfg(unix)]
    pub(crate) fn delegated(&self, request: &Value) -> Result<super::delegated_models::Grant> {
        let token=request["token"].as_str().ok_or("delegation_required")?;
        let state=self.0.lock().map_err(|_|"controller_poisoned")?;
        let grant=state.grants.get(token).ok_or("delegation_unavailable")?;
        if request["sessionId"]!=grant.expected["sessionId"] {return Err("delegation_session_changed".into());}
        Ok(grant.clone())
    }
    pub(crate) fn occupied(&self) -> bool { self.0.lock().unwrap_or_else(|error| error.into_inner()).owner.is_some() }
    pub(crate) fn epoch(&self) -> u64 { self.0.lock().unwrap_or_else(|error| error.into_inner()).epoch }
    pub(crate) fn snapshot(&self) -> Value {
        let state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        #[cfg(unix)]
        let peer=state.owner.as_ref().and_then(|owner|owner.peer.as_ref()).map(|(pid,start)|json!({"pid":pid,"startIdentity":start}));
        #[cfg(not(unix))]
        let peer:Option<Value>=None;
        json!({"epoch":state.epoch,"owner":state.owner.as_ref().map(|owner| &owner.fence),"peer":peer,
            "shown":state.owner.as_ref().and_then(|owner| owner.shown)})
    }
    pub(crate) fn pending(&self, id: &str, pending: bool) {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        if pending { state.pending.insert(id.to_owned()); }
        else { state.pending.remove(id); }
    }
    pub(crate) fn claim(&self, connection_id: String, captured_epoch: u64, handoff: Option<&Fence>, output: delivery::Sender) -> Result<Lease> {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        if state.owner.is_some() && handoff.is_none() { return Err("busy".into()); }
        if captured_epoch != state.epoch { return Err("stale_controller_epoch".into()); }
        match (&state.owner, handoff) {
            (None, None) => {}
            (Some(owner), Some(expected)) if &owner.fence == expected
                && state.offer.as_ref().is_some_and(|offer| offer.target == connection_id && offer.until > Instant::now()) => {}
            _ => return Err("handoff_not_authorized".into()),
        }
        let epoch = state.epoch.checked_add(1).ok_or("controller_epoch_exhausted")?;
        if let Some(owner) = state.owner.take() { owner.output.close("controller_handoff", None); }
        state.epoch = epoch;
        let fence = Fence { connection_id, epoch };
        state.owner = Some(Owner { fence:fence.clone(), output, #[cfg(unix)] peer:None, shown:None }); state.offer = None;
        Ok(Lease { controller:self.clone(), fence })
    }
    pub(crate) fn release(&self, fence: &Fence) -> bool {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        if !state.owner.as_ref().is_some_and(|owner| &owner.fence == fence) { return false; }
        if let Some(owner) = state.owner.take() { owner.output.close("controller_released", None); }
        state.epoch = state.epoch.saturating_add(1); state.offer = None;
        true
    }
}

impl Lease {
    pub(crate) async fn admit(&self, sender: &mpsc::Sender<EngineCommand>, command: EngineCommand) -> Result<()> {
        let permit = sender.reserve().await.map_err(|_| "engine command channel closed")?;
        let state = self.controller.0.lock().unwrap_or_else(|error| error.into_inner());
        if !state.owner.as_ref().is_some_and(|owner| owner.fence == self.fence && !owner.output.is_closed()) {
            return Err("stale_controller_epoch".into());
        }
        permit.send(command);
        Ok(())
    }
    pub(crate) fn current(&self) -> bool {
        self.controller.0.lock().unwrap_or_else(|error| error.into_inner()).owner.as_ref()
            .is_some_and(|owner| owner.fence == self.fence && !owner.output.is_closed())
    }
    pub(crate) fn state(&self) -> Value { json!({"lease":self.fence,"current":self.current(),"controller":self.controller.snapshot()}) }
    pub(crate) fn view(&self, shown: Option<bool>) -> Value {
        let mut state = self.controller.0.lock().unwrap_or_else(|error| error.into_inner());
        if let Some(owner) = state.owner.as_mut().filter(|owner| owner.fence == self.fence) {
            owner.shown = shown;
        }
        json!({"shown":shown})
    }
    pub(crate) fn offer(&self, target: &str, epoch: u64) -> Result<Value> {
        let mut state = self.controller.0.lock().unwrap_or_else(|error| error.into_inner());
        if epoch != self.fence.epoch || !state.owner.as_ref().is_some_and(|owner| owner.fence == self.fence && !owner.output.is_closed()) {
            return Err("stale_controller_epoch".into());
        }
        if !state.pending.contains(target) || target == self.fence.connection_id { return Err("handoff_target_not_pending".into()); }
        state.offer = Some(Offer { target:target.into(), until:Instant::now()+Duration::from_secs(5) });
        Ok(json!({"from":self.fence,"targetConnectionId":target,"expiresInMs":5000,"disposition":"offered"}))
    }
}

#[cfg(unix)]
#[derive(Clone)]
pub(crate) struct DelegatedLease { owner: std::sync::Weak<Mutex<State>>, fence: Fence }
#[cfg(unix)]
impl DelegatedLease {
    pub(crate) fn current(&self) -> Option<Lease> {
        let controller=Controller(self.owner.upgrade()?);
        let lease=Lease {controller,fence:self.fence.clone()};
        lease.current().then_some(lease)
    }
}
#[cfg(unix)]
impl Lease {
    pub(crate) fn bind_peer(&self, stream: &tokio::net::UnixStream) {
        let peer=super::delegated_models::peer_process(stream).ok();
        if let Ok(mut state)=self.controller.0.lock() {
            if let Some(owner)=state.owner.as_mut().filter(|owner|owner.fence==self.fence){owner.peer=peer;}
        }
    }
    pub(crate) fn delegate_models(&self, expected: Value) -> Result<Value> {
        use std::{io::Write,os::unix::fs::OpenOptionsExt};
        if expected["sessionId"].as_str().is_none() || expected["sessionGeneration"].as_u64().is_none() {
            return Err("delegation_snapshot_invalid".into());
        }
        let mut state=self.controller.0.lock().map_err(|_|"controller_poisoned")?;
        if !state.owner.as_ref().is_some_and(|owner|owner.fence==self.fence&&!owner.output.is_closed()) {
            return Err("stale_controller_epoch".into());
        }
        let peer=state.owner.as_ref().and_then(|owner|owner.peer.clone()).ok_or("delegation_controller_process_unavailable")?;
        let engine=super::delegated_models::process_identity(std::process::id())?;
        for grant in state.grants.values() {
            if grant.epoch==self.fence.epoch && grant.expected["sessionId"]==expected["sessionId"]
                && grant.expected["sessionGeneration"]==expected["sessionGeneration"] {
                return Ok(json!({"delegationFile":grant.publication,"controllerEpoch":self.fence.epoch,"scope":"session-model-only","revocation":"controller-change","sessionId":expected["sessionId"],"sessionGeneration":expected["sessionGeneration"]}));
            }
        }
        let generation=expected["sessionGeneration"].as_u64();
        retire_revoked(&mut state, generation);
        let socket=state.socket.as_ref().ok_or("delegation_requires_root_socket")?.clone();
        let grant_id=uuid::Uuid::new_v4().simple().to_string();
        let token=uuid::Uuid::new_v4().to_string();
        let publication=socket.with_extension(format!("models-{grant_id}.json"));
        let mut file=std::fs::OpenOptions::new().write(true).create_new(true).mode(0o600)
            .open(&publication)?;
        let metadata=json!({"schema":"ox.native-model-delegation.v1","socket":socket,
            "runtimeIdentity":crate::agent::identity::runtime(),"engineProcess":{"pid":engine.0,"startIdentity":engine.1},
            "controllerProcess":{"pid":peer.0,"startIdentity":peer.1},"sessionId":expected["sessionId"],
            "sessionGeneration":expected["sessionGeneration"],"source":expected["source"],"controllerEpoch":self.fence.epoch,"token":token});
        file.write_all(&serde_json::to_vec(&metadata)?)?;file.sync_all()?;
        let grant=super::delegated_models::Grant::new(DelegatedLease {owner:Arc::downgrade(&self.controller.0),fence:self.fence.clone()},expected.clone(),publication.clone(),self.fence.epoch);
        state.grants.insert(token,grant);
        Ok(json!({"delegationFile":publication,"controllerEpoch":self.fence.epoch,
            "scope":"session-model-only","revocation":"controller-change","sessionId":expected["sessionId"],"sessionGeneration":expected["sessionGeneration"]}))
    }
}

#[cfg(unix)]
const ORIGINAL_RETENTION: Duration = Duration::from_secs(if false { 0 } else { 600 });

#[cfg(unix)]
fn retire_revoked(state: &mut State, generation: Option<u64>) {
    let live = state.owner.as_ref().filter(|owner| !owner.output.is_closed()).map(|owner| owner.fence.epoch);
    let now = Instant::now();
    state.grants.retain(|_, grant| {
        let superseded = generation.is_some_and(|generation|
            grant.expected["sessionGeneration"].as_u64().is_some_and(|granted| granted < generation));
        if Some(grant.epoch) == live && !superseded { return true; }
        let revoked = *grant.revoked_at.get_or_insert(now);
        let keep = grant.outstanding() > 0 || grant.unresolved() || revoked.elapsed() < ORIGINAL_RETENTION;
        if !keep { let _ = std::fs::remove_file(&grant.publication); }
        keep
    });
}

