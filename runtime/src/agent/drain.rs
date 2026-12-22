use super::{identity::Expected, state::AgentState};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;
use tokio::time::Instant;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DrainPolicy {
    RefuseBusy,
    Wait,
}

pub struct State {
    expected: Expected,
    operation_id: String,
    deadline: Instant,
}

fn busy(state: &AgentState) -> bool {
    state.has_in_flight_work()
        || state.pending_approval.is_some()
        || !state.storage_jobs.is_empty()
        || crate::tools::process_group::custody_pending() != 0
}

pub fn deadline(state: &AgentState) -> Option<Instant> {
    state.drain.as_ref().map(|drain| drain.deadline)
}

pub async fn wait_deadline(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => tokio::time::sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

pub fn admit(
    state: &mut AgentState,
    expected: Expected,
    policy: DrainPolicy,
    deadline_ms: u64,
) -> Result<Value, String> {
    state.publish_identity();
    if !expected.matches(&state.observation.borrow()) {
        return Err("stale runtime or session identity".into());
    }
    if state.shutdown || state.drain.is_some() {
        return Ok(state.observation.borrow().lifecycle.clone());
    }
    if policy == DrainPolicy::RefuseBusy && busy(state) {
        return Err("runtime busy; drain refused without closing admission".into());
    }
    let operation_id = uuid::Uuid::new_v4().to_string();
    let receipt = json!({
        "schema":"ox.control.v1","operationId":operation_id,"runtimeIdentity":super::identity::runtime(),
        "sessionId":expected.session_id,"sessionGeneration":expected.session_generation,
        "phase":"draining","policy":policy,"deadlineMs":deadline_ms,
        "admissionClosed":true,"engineStopped":false,"journaled":true,
        "socketRemoved":false,"processExited":null
    });
    state.session.record_execution("runtime_drain_requested", receipt.clone())
        .map_err(|error| error.to_string())?;
    state.drain = Some(State {
        expected, operation_id, deadline: Instant::now() + Duration::from_millis(deadline_ms),
    });
    state.observation.send_modify(|observation| observation.lifecycle = receipt.clone());
    poll(state);
    Ok(state.observation.borrow().lifecycle.clone())
}

pub fn poll(state: &mut AgentState) {
    let Some(drain) = state.drain.as_ref() else { return; };
    if state.shutdown { return; }
    let expected = drain.expected.clone();
    let operation_id = drain.operation_id.clone();
    let expired = Instant::now() >= drain.deadline;
    if !expired && !busy(state) {
        let snapshot = state.snapshot();
        let readback = json!({"model":snapshot["model"],"thinkingLevel":snapshot["thinkingLevel"],
            "accountPolicy":snapshot["accountPolicy"],"authDispatchPolicy":snapshot["authDispatchPolicy"],
            "toolPolicy":snapshot["toolPolicy"],"frontier":state.session.canonical_frontier()});
        match state.request_stop("staged_update", Some(&expected)) {
            Ok(_) => {
                state.observation.send_modify(|observation| {
                    observation.lifecycle["drainOperationId"] = json!(operation_id);
                    observation.lifecycle["admissionClosed"] = json!(true);
                    observation.lifecycle["resumeReadback"] = readback;
                });
            }
            Err(error) => {
                state.observation.send_modify(|observation| {
                    observation.lifecycle["phase"] = json!("drain_failed");
                    observation.lifecycle["error"] = json!(error);
                });
                if let Some(drain) = &mut state.drain {
                    drain.deadline = Instant::now() + Duration::from_secs(1);
                }
            }
        }
    } else if expired {
        let mut receipt = state.observation.borrow().lifecycle.clone();
        receipt["phase"] = json!("drain_timed_out");
        receipt["admissionClosed"] = json!(false);
        match state.session.record_execution("runtime_drain_timed_out", receipt.clone()) {
            Ok(()) => {
                state.drain = None;
                state.observation.send_modify(|observation| observation.lifecycle = receipt);
                if let Err(error) = super::admission::queue_carried(state) { eprintln!("carried admission queueing failed: {error}"); }
            }
            Err(error) => {
                state.observation.send_modify(|observation| {
                    observation.lifecycle["phase"] = json!("drain_failed");
                    observation.lifecycle["error"] = json!(error.to_string());
                    observation.lifecycle["journaled"] = json!(false);
                });
                if let Some(drain) = &mut state.drain {
                    drain.deadline = Instant::now() + Duration::from_secs(1);
                }
            }
        }
    }
}

