use super::{
    client::{Client, Request},
    stream::StreamEvent,
};
use serde_json::Value;
use tokio::sync::mpsc;

pub struct Summary {
    pub text: String,
    pub usage: Option<Value>,
}

pub async fn collect(client: &impl Client, request: Request) -> Result<Summary, String> {
    collect_inner(client, request, None).await
}

pub type DispatchReceipts = mpsc::Sender<(Value, tokio::sync::oneshot::Sender<Result<(), String>>)>;

pub async fn collect_with_dispatch(client: &impl Client, request: Request, dispatch: DispatchReceipts) -> Result<Summary, String> {
    collect_inner(client, request, Some(dispatch)).await
}

async fn collect_inner(client: &impl Client, request: Request, dispatch: Option<DispatchReceipts>) -> Result<Summary, String> {
    let (output, mut events) = mpsc::channel(128);
    let task = client.stream(request, output);
    tokio::pin!(task);
    let mut completed = None;
    let mut closed = false;
    let mut done = false;
    let mut text = String::new();
    let mut thinking = String::new();
    let mut metadata: Option<Value> = None;
    while !closed || completed.is_none() {
        tokio::select! {
            result = &mut task, if completed.is_none() => completed = Some(result),
            event = events.recv(), if !closed => match event {
                None => closed = true,
                Some(_) if done => return Err("summary event after Done".into()),
                Some(StreamEvent::Token(delta)) => text.push_str(&delta),
                Some(StreamEvent::Thinking(delta)) => thinking.push_str(&delta),
                Some(StreamEvent::ToolCall { .. } | StreamEvent::ToolArgument { .. }) => return Err("Summarization attempted to call a tool".into()),
                Some(StreamEvent::Metadata(value)) => {
                    if metadata.is_some() || !value.is_object() { return Err("invalid summary metadata".into()); }
                    metadata = Some(value);
                }
                Some(StreamEvent::FailureFacts(_)) => {}
                Some(StreamEvent::RequestTiming(_))=>{}
                Some(StreamEvent::AuthDispatch { receipt, acknowledge }) => {
                    if let Some(dispatch) = &dispatch {
                        let (owner_ack, committed) = tokio::sync::oneshot::channel();
                        dispatch.send((receipt, owner_ack)).await.map_err(|_| "summary auth receipt owner closed")?;
                        let result = committed.await.map_err(|_| "summary auth receipt acknowledgement lost")?;
                        let _ = acknowledge.send(result.clone());
                        result?;
                    } else {
                        let _ = acknowledge.send(Err("summary auth dispatch receipt owner unavailable".into()));
                        return Err("summary auth dispatch receipt owner unavailable".into());
                    }
                }
                Some(StreamEvent::Done) => done = true,
            }
        }
        if text.len() + thinking.len() > 512 * 1024 {
            return Err("summary exceeds 512 KiB output limit".into());
        }
    }
    completed.ok_or("missing summary completion")??;
    if !done {
        return Err("summary stream closed without Done".into());
    }
    if let Some(metadata) = &metadata {
        match metadata["stopReason"].as_str() {
            Some("length") => return Err(
                "Summarization failed: generation hit the token cap and the summary is incomplete"
                    .into(),
            ),
            Some("error" | "aborted" | "toolUse") => {
                return Err("Summarization did not complete successfully".into())
            }
            Some("stop") | None => {}
            _ => return Err("unsupported summary stop reason".into()),
        }
    }
    if text.trim().is_empty() {
        return Err("Summarization returned empty text".into());
    }
    let usage = metadata.and_then(|metadata| {
        metadata
            .get("usage")
            .filter(|usage| !usage.is_null())
            .cloned()
    });
    if usage.as_ref().is_some_and(|usage| !usage.is_object()) {
        return Err("invalid summary usage".into());
    }
    Ok(Summary { text, usage })
}
