use super::tree::Session;
use ox_session_markdown::{conversation as conversation_json, document, Form, Header, Scope};
use serde_json::Value;
use std::ffi::OsString;
use std::path::Path;

pub fn export(args: impl Iterator<Item = OsString>) -> std::result::Result<String, String> {
    let mut args = args.map(|arg| arg.into_string().map_err(|_| "export-markdown takes text arguments".to_owned()));
    let mut positional = Vec::new();
    let mut turn = None;
    let mut body = false;
    while let Some(arg) = args.next() {
        let arg = arg?;
        match arg.as_str() {
            "--turn" => turn = Some(args.next().ok_or_else(|| "--turn needs a message id".to_owned())??),
            "--body" => body = true,
            _ => positional.push(arg),
        }
    }
    let [id, cwd, journal] = positional.as_slice() else {
        return Err("export-markdown needs a session id, a cwd and a journal".to_owned());
    };
    let scope = turn.as_deref().map_or(Scope::Session, Scope::Turn);
    read(id, cwd, journal, |header, entries| {
        document(header, entries, &scope, if body { Form::Body } else { Form::Document })
    })?
}

pub fn conversation(args: impl Iterator<Item = OsString>) -> std::result::Result<String, String> {
    let args = args
        .map(|arg| arg.into_string().map_err(|_| "read-conversation takes text arguments".to_owned()))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let [id, cwd, journal] = args.as_slice() else {
        return Err("read-conversation needs a session id, a cwd and a journal".to_owned());
    };
    read(id, cwd, journal, |header, entries| conversation_json(header, entries).to_string())
}

fn read<T>(id: &str, cwd: &str, journal: &str, write: impl FnOnce(&Header<'_>, &[Value]) -> T) -> std::result::Result<T, String> {
    let session = Session::read_snapshot(Path::new(journal)).map_err(|error| error.to_string())?;
    let entries: Vec<Value> = session.active_entries().into_iter().cloned().collect();
    let model = entries
        .iter()
        .rev()
        .find(|entry| entry["type"] == "model_change")
        .and_then(|entry| entry["modelId"].as_str());
    let header = Header {
        id,
        provider: "ox",
        title: super::naming::name(&session),
        model,
        cwd: Some(cwd).filter(|cwd| !cwd.is_empty()).or(session.header["cwd"].as_str()),
        started_at: session.header["timestamp"].as_str(),
    };
    Ok(write(&header, &entries))
}
