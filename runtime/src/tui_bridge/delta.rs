use crate::agent::types::EngineEvent;
use serde_json::{json, Value};

pub fn packets(event: EngineEvent) -> Vec<Value> {
    observation_packets(&event)
}

pub(crate) fn observation_packets(event: &EngineEvent) -> Vec<Value> {
    match event {
        EngineEvent::Canonical(bytes) => {
            if let Ok(record) = ox_protocol::canonical::journal::Record::from_line(bytes) {
                if let ox_protocol::canonical::journal::Event::Lifecycle { name, payload } = record.body {
                    if name == "output_turn_started" || name == "output_turn_completed" {
                        let mut packet = payload.clone();
                        packet["type"] = json!(name);
                        return vec![packet];
                    }
                }
            }
            vec![]
        }
        EngineEvent::CanonicalReplayEnd => vec![],
        EngineEvent::FailureFacts(value) => vec![json!({"type":"turn_failure_facts","facts":value})],
        EngineEvent::ThinkingResolved{configured,level}=>vec![json!({"type":"thinking_resolved","configured":configured,"level":level})],
        EngineEvent::PlanUpdate(value)=>vec![json!({"type":"plan_update","plan":value["plan"]})],
        EngineEvent::PlanProposed(value)=>vec![json!({"type":"plan_proposed","document":value})],
        EngineEvent::Prediction(value)=>vec![json!({"type":"prediction","text":value["text"],"sessionGeneration":value["sessionGeneration"]})],
        EngineEvent::LoopState(value)=>{let mut value=value.clone();value["type"]=json!("loop_state");vec![value]},
        EngineEvent::BranchSummaryStart => vec![json!({"type":"branch_summary_start"})],
        EngineEvent::BranchSummaryEnd => vec![json!({"type":"branch_summary_end"})],
        EngineEvent::BashDelta(delta) => vec![json!({"type":"bash_execution_update","delta":delta})],
        EngineEvent::BashEnd { .. } => vec![],
        EngineEvent::ToolArgumentPreview{id,text} => vec![json!({"type":"tool_argument_preview",
            "tool_call_id":id,"field":"arguments","text":text})],
        EngineEvent::CompactionStart { reason } => vec![json!({"type":"compaction_start","reason":reason.as_str()})],
        EngineEvent::CompactionEnd { reason, result, aborted, will_retry, will_continue, error } => {
            let mut packet = json!({"type":"compaction_end","reason":reason.as_str(),"aborted":aborted,"willRetry":will_retry,"willContinue":will_continue});
            if let Some(result) = result { packet["result"] = result.clone(); }
            if let Some(error) = error { packet["errorMessage"] = json!(error); }
            vec![packet]
        }
        EngineEvent::CompactionRetry { attempt, max_attempts, delay_ms, error } => vec![json!({
            "type":"summarization_retry_scheduled","attempt":attempt,"maxAttempts":max_attempts,"delayMs":delay_ms,"errorMessage":error})],
        EngineEvent::CompactionRetryAttempt { reason } => vec![json!({"type":"summarization_retry_attempt_start","source":"compaction","reason":reason.as_str()})],
        EngineEvent::CompactionRetryEnd => vec![json!({"type":"summarization_retry_finished"})],
        EngineEvent::RetryStart {
            attempt,
            max_attempts,
            delay_ms,
            error,
        } => vec![json!({
            "type":"auto_retry_start","attempt":attempt,"maxAttempts":max_attempts,"delayMs":delay_ms,"errorMessage":error})],
        EngineEvent::RetryEnd { attempt, error } => {
            let mut packet =
                json!({"type":"auto_retry_end","attempt":attempt,"success":error.is_none()});
            if let Some(error) = error {
                packet["finalError"] = json!(error);
            }
            vec![packet]
        }
        EngineEvent::Queue(queue) => {
            let mut queue=queue.clone();
            queue["type"] = json!("queue_update");
            vec![queue]
        }
        EngineEvent::Barrier(_) => vec![],
        EngineEvent::MessageStart => {
            vec![json!({"type":"message_start","message":{"role":"assistant","content":[]}})]
        }
        EngineEvent::MessageEnd(message) => vec![json!({"type":"message_end","message":message})],
        EngineEvent::ToolStart(call) => vec![
            json!({"type":"tool_execution_start","toolCallId":call["id"],"toolName":call["name"],"args":call["arguments"]}),
        ],
        EngineEvent::ToolDelta { id, delta } => {
            vec![json!({"type":"tool_execution_update","toolCallId":id,"delta":delta})]
        }
        EngineEvent::ToolEnd(result) => vec![
            json!({"type":"tool_execution_end","toolCallId":result["toolCallId"],"toolName":result["toolName"],"isError":result["isError"],"result":result}),
        ],
        EngineEvent::Hook(obs) => match obs {
            crate::tools::hooks::HookObservation::Start {
                hook_run_id,
                parent_tool_call_id,
                hook_name,
                phase,
            } => vec![json!({
                "type": "hook_start",
                "schema": "ox.hook.v1",
                "hook_run_id": hook_run_id,
                "parent_tool_call_id": parent_tool_call_id,
                "hook_name": hook_name,
                "phase": phase,
                "source": "live",
            })],
            crate::tools::hooks::HookObservation::End {
                hook_run_id,
                parent_tool_call_id,
                hook_name,
                phase,
                status,
                exit_code,
                duration_ms,
                error,
            } => {
                let is_err = status != "completed" || exit_code.is_some_and(|c| c != 0) || error.is_some();
                let mut packet = json!({
                    "type": if is_err { "hook_error" } else { "hook_completed" },
                    "schema": "ox.hook.v1",
                    "hook_run_id": hook_run_id,
                    "parent_tool_call_id": parent_tool_call_id,
                    "hook_name": hook_name,
                    "phase": phase,
                    "status": status,
                    "exit_code": exit_code,
                    "duration_ms": duration_ms,
                    "source": "live",
                });
                if let Some(err) = error {
                    packet["error"] = json!(err);
                }
                vec![packet]
            }
        },
        EngineEvent::Start => vec![
            json!({"type":"agent_start"}),
        ],
        EngineEvent::Token(delta) => vec![json!({"type":"message_update",
            "assistantMessageEvent":{"type":"text_delta","contentIndex":0,"delta":delta}})],
        EngineEvent::Thinking(delta) => vec![json!({"type":"message_update",
            "assistantMessageEvent":{"type":"thinking_delta","contentIndex":0,"delta":delta}})],
        EngineEvent::End { message, error } => {
            let mut packets = vec![];
            if let Some(message) = message {
                packets.push(json!({"type":"message_end","message":message}));
            }
            if error.as_deref().is_some_and(ox_wire::aborted::is_abort) {
                packets.push(ox_wire::aborted::message_end());
            } else if let Some(error) = error {
                packets.push(
                    json!({"type":"response","command":"prompt","success":false,"error":error}),
                );
            }
            packets.push(json!({"type":"agent_end","messages":[],"willRetry":false}));
            packets.push(json!({"type":"agent_settled"}));
            packets
        }
    }
}

