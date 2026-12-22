use serde_json::Value;
use tokio::sync::oneshot;

pub enum EngineCommand {
    CacheWarming { policy:ox_ai::prompt_cache::Warming, reply:oneshot::Sender<Value> },
    CacheWarmDue { generation:u64, token:uuid::Uuid },
    SideCompleted {id:String,result:Result<Value,String>},
    SideReceipt {
        session: String,
        event: &'static str,
        receipt: Value,
        acknowledge: oneshot::Sender<Result<(), String>>,
    },
    DiagnosticReady { report: super::diagnostics::Report },
    PreparedImages { id: u64, result: Result<Vec<Value>, String> },
    PreparedPrompt { text: String, images: Vec<Value>, reply: PromptReply },
    CommandsClosed,
    AdmitPrompt {
        session_id: String,
        admission_id: String,
        input: super::admission::Input,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Admission {
        session_id: String,
        admission_id: String,
        action: super::admission::Action,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    ListAdmissions {
        session_id: String,
        after: Option<String>,
        limit: usize,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Drain {
        expected: super::identity::Expected,
        policy: super::drain::DrainPolicy,
        deadline_ms: u64,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    GetCanonicalTarget {
        expected: super::identity::Expected,
        reply: oneshot::Sender<Result<crate::tui_bridge::replay::Target, String>>,
    },
    ChildDelivery { delivery: super::queue::Delivery, text: String, reply: oneshot::Sender<Result<Value, String>> },
    ExternalPrompt {
        prompt: ox_protocol::prompt::PromptSubmission,
        mode: ox_protocol::prompt::PromptMode,
        reply: oneshot::Sender<Result<bool, String>>,
    },
    GraphPacket {packet:super::graph::Packet,reply:oneshot::Sender<Result<Value,String>>},
    DecideExecution { id: String, allow: bool, reply: oneshot::Sender<Result<Value,String>> },
    HumanInputReply {request:Value,reply:oneshot::Sender<Result<Value,String>>},
    AgentControl { request: Value, reply: oneshot::Sender<Result<Value, String>> },
    NavigateSummary {
        entry_id: String,
        label: Option<String>,
        instructions: Option<String>,
        reply: oneshot::Sender<crate::Result<Value>>,
    },
    Bash { command: String, excluded: bool, reply: oneshot::Sender<Result<Value, String>> },
    AbortBash { reply: oneshot::Sender<()> },
    GetSkills { reply: oneshot::Sender<Result<Value, String>> },
    GetTemplates { reply: oneshot::Sender<Result<Value, String>> },
    GetCommands { reply: oneshot::Sender<Result<Value, String>> },
    GetEntries { since: Option<String>, reply: oneshot::Sender<Result<Value, String>> },
    SubmitQueued { text: String, follow_up: bool, generation: u64, reply: oneshot::Sender<Result<Value, String>> },
    EnqueueImages { text: String, images: Vec<Value>, follow_up: bool, generation: Option<u64>, reply: oneshot::Sender<Result<Value, String>> },
    ResumeQueued,
    RetryTurn { reply: oneshot::Sender<Result<Value, String>> },
    SideQuestion {question:String,reply:oneshot::Sender<Result<Value,String>>},
    Loop {operation:String,config:Option<super::looping::Config>,expected:super::identity::Expected,reply:oneshot::Sender<Result<Value,String>>},
    LanguageServer {action:ox_protocol::ui::LanguageServerAction,expected:super::identity::Expected,reply:oneshot::Sender<Result<Value,String>>},
    CompactThenModel {provider:String,id:String,reply:oneshot::Sender<Result<Value,String>>},
    Plan {operation:String,notes:Option<String>,document_id:Option<String>,expected:Option<super::identity::Expected>,reply:oneshot::Sender<Result<Value,String>>},
    SetCompaction { enabled: bool, reply: oneshot::Sender<Result<Value, String>> },
    Compact { instructions: Option<String>, reply: oneshot::Sender<Result<Value, String>> },
    AbortCompaction { reply: oneshot::Sender<()> },
    AbortRetry {
        reply: oneshot::Sender<()>,
    },
    SetRetry {
        enabled: bool,
        reply: oneshot::Sender<Value>,
    },
    Settings {
        change: super::settings::Change,
        persist: bool,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    QueueMode {
        follow_up: bool,
        all: bool,
        reply: oneshot::Sender<Value>,
    },
    Enqueue {
        text: String,
        follow_up: bool,
        admission_id: Option<String>,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    ClearQueue {
        reply: oneshot::Sender<Value>,
    },
    Prompt {
        text: String,
        images: Vec<Value>,
        reply: oneshot::Sender<Result<(), String>>,
    },
    RpcPrompt {
        text: String,
        images: Vec<Value>,
        streaming_behavior: Option<StreamingBehavior>,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Abort {
        reply: oneshot::Sender<()>,
    },
    GetState {
        reply: oneshot::Sender<Value>,
    },
    GetBootstrap {
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Stop {
        reason: &'static str,
        expected: Option<super::identity::Expected>,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Inspect {
        query: Query,
        reply: oneshot::Sender<Value>,
    },
    Shutdown,
    NewSession {
        reply: oneshot::Sender<crate::Result<Value>>,
    },
    NewSessionLinked {
        parent_session: String,
        reply: oneshot::Sender<crate::Result<Value>>,
    },
    Handoff {
        instructions: Option<String>,
        reply: oneshot::Sender<crate::Result<Value>>,
    },
    Fork {
        entry_id: Option<String>,
        share_cache: bool,
        reply: oneshot::Sender<crate::Result<Value>>,
    },
    Navigate {
        entry_id: String,
        label: Option<String>,
        reply: oneshot::Sender<crate::Result<Value>>,
    },
    Label {
        entry_id: String,
        label: Option<String>,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Rewind {
        turn: Option<usize>,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    RewindExact {
        entry_id: String,
        expected: super::identity::Expected,
        frontier: Value,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Switch {
        path: std::path::PathBuf,
        cwd: Option<std::path::PathBuf>,
        reply: oneshot::Sender<crate::Result<Value>>,
    },
    Export {
        path: std::path::PathBuf,
        reply: oneshot::Sender<crate::Result<Value>>,
    },
    ExportHtml {
        path: Option<std::path::PathBuf>,
        reply: oneshot::Sender<crate::Result<Value>>,
    },
    Import {
        path: std::path::PathBuf,
        cwd: Option<std::path::PathBuf>,
        reply: oneshot::Sender<crate::Result<Value>>,
    },
    Delete {
        path: std::path::PathBuf,
        reply: oneshot::Sender<Result<Value, String>>,
    },
    Rename {
        name: String,
        path: Option<std::path::PathBuf>,
        reply: oneshot::Sender<Result<Value, String>>,
    },
}

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamingBehavior {
    Steer,
    FollowUp,
}

pub enum PromptReply {
    InProcess(oneshot::Sender<Result<(), String>>),
    Rpc(oneshot::Sender<Result<Value, String>>),
}

impl PromptReply {
    pub fn send(self, result: Result<(), String>) {
        match self {
            Self::InProcess(reply) => { let _ = reply.send(result); }
            Self::Rpc(reply) => {
                let _ = reply.send(result.map(|()| serde_json::json!({"disposition":"started"})));
            }
        }
    }
}

pub enum Query {
    LastAssistantText,
    Queue,
    ForkMessages,
    Models,
    ModelRefreshPlan,
    ModelControl,
    ThinkingLevels,
    Messages,
    Entries,
    Stats,
    Tree,
}

#[derive(Debug)]
pub enum EngineEvent {
    Canonical(Vec<u8>),
    CanonicalReplayEnd,
    BranchSummaryStart,
    BranchSummaryEnd,
    BashDelta(String),
    BashEnd { cancelled: bool },
    CompactionStart { reason: CompactionReason },
    CompactionEnd { reason: CompactionReason, result: Option<Value>, aborted: bool, will_retry: bool, will_continue: bool, error: Option<String> },
    CompactionRetry { attempt: u32, max_attempts: u32, delay_ms: u64, error: String },
    CompactionRetryAttempt { reason: CompactionReason },
    CompactionRetryEnd,
    RetryStart {
        attempt: u32,
        max_attempts: u32,
        delay_ms: u64,
        error: String,
    },
    RetryEnd {
        attempt: u32,
        error: Option<String>,
    },
    Queue(Value),
    Barrier(oneshot::Sender<()>),
    Start,
    MessageStart,
    FailureFacts(Value),
    ThinkingResolved { configured:String, level:String },
    PlanUpdate(Value),
    PlanProposed(Value),
    Prediction(Value),
    LoopState(Value),
    MessageEnd(Value),
    ToolStart(Value),
    ToolArgumentPreview { id: String, text: String },
    ToolDelta {
        id: String,
        delta: String,
    },
    ToolEnd(Value),
    Hook(crate::tools::hooks::HookObservation),
    Token(String),
    Thinking(String),
    End {
        message: Option<Value>,
        error: Option<String>,
    },
}

#[derive(Clone, Copy, Debug)]
pub enum CompactionReason {
    Manual,
    Threshold,
    Overflow,
}

impl CompactionReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Manual => "manual",
            Self::Threshold => "threshold",
            Self::Overflow => "overflow",
        }
    }
}
