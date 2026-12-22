use serde::Serialize;
use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelIdentity {
    pub class: String,
    pub family: String,
    pub revision: Option<String>,
}

pub fn classify(id: &str) -> Option<ModelIdentity> {
    let id = id.rsplit('/').next()?.to_ascii_lowercase().replace('.', "-");
    let tokens: Vec<_> = id.split('-').filter(|part| !part.is_empty()).collect();
    let class = *tokens.first()?;
    if !matches!(class, "claude" | "gpt" | "grok" | "gemini") { return None; }
    let mut family = Vec::new();
    let mut revision = Vec::new();
    for token in tokens.iter().skip(1) {
        if token.bytes().all(|b| b.is_ascii_digit()) {
            if token.len() == 8 { continue; }
            if token.len() > 3 { return None; }
            revision.push(*token);
        } else if matches!(*token, "latest" | "preview" | "exp") {
            continue;
        } else if matches!(*token, "opus" | "sonnet" | "haiku" | "pro" | "flash" | "lite"
            | "mini" | "nano" | "codex" | "sol" | "astra" | "luna" | "code" | "fast"
            | "thinking" | "nonthinking") {
            family.push(*token);
        } else { return None; }
    }
    if family.is_empty() && revision.is_empty() { return None; }
    Some(ModelIdentity {
        class: class.into(), family: family.join("-"),
        revision: (!revision.is_empty()).then(|| revision.join(".")),
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ServedModelSubstitution {
    pub provider: String,
    pub requested: String,
    pub served: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_host: Option<String>,
}

#[derive(Default)]
pub struct SubstitutionTracker {
    announced: BTreeSet<(String, String, String)>,
}

impl SubstitutionTracker {
    pub fn observe(&mut self, provider: &str, requested: &str, served: Option<&str>,
        host: Option<&str>) -> Option<ServedModelSubstitution> {
        let served = served.filter(|value| !value.is_empty() && *value != requested)?;
        let wanted = classify(requested)?;
        let actual = classify(served)?;
        if wanted.class == actual.class && wanted.family == actual.family
            && (wanted.revision.is_none() || actual.revision.is_none() || wanted.revision == actual.revision) {
            return None;
        }
        if !self.announced.insert((provider.into(), requested.into(), served.into())) { return None; }
        Some(ServedModelSubstitution { provider: provider.into(), requested: requested.into(),
            served: served.into(), upstream_host: host.map(str::to_owned) })
    }
}

