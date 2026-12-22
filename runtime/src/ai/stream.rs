use serde_json::Value;

#[derive(Debug)]
pub enum StreamEvent {
    Token(String),
    Thinking(String),
    ToolArgument { id: String, delta: String },
    Metadata(Value),
    RequestTiming(super::speed::Timing),
    FailureFacts(Value),
    AuthDispatch {
        receipt: Value,
        acknowledge: tokio::sync::oneshot::Sender<Result<(), String>>,
    },
    ToolCall {
        id: String,
        name: String,
        arguments: Value,
    },
    Done,
}
