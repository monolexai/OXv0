use super::{fork, tree::Session};
use crate::Result;
use serde_json::json;

pub struct Branch {
    leaf: Option<String>,
    label: Option<(String, String)>,
    pub draft: Option<String>,
    summary: Option<(String, String, Option<serde_json::Value>)>,
}

impl Branch {
    pub fn prepare(session: &Session, target: &str, label: Option<String>) -> Result<Self> {
        if session.leaf_id() == Some(target) {
            return Ok(Self {
                leaf: Some(target.into()),
                label: None,
                draft: None,
                summary: None,
            });
        }
        let entry = session
            .entries()
            .iter()
            .find(|entry| entry["id"] == target)
            .ok_or("unknown tree entry")?;
        let editable = entry["type"] == "custom_message"
            || (entry["type"] == "message" && entry["message"]["role"] == "user");
        let draft = editable.then(|| {
            fork::text(if entry["type"] == "message" {
                &entry["message"]["content"]
            } else {
                &entry["content"]
            })
        });
        let leaf = if editable {
            entry["parentId"].as_str().map(str::to_owned)
        } else {
            Some(target.into())
        };
        Ok(Self {
            leaf,
            label: label
                .filter(|label| !label.is_empty())
                .map(|label| (target.into(), label)),
            draft,
            summary: None,
        })
    }

    pub fn destination(&self) -> Option<&str> { self.leaf.as_deref() }

    pub fn with_summary(mut self, from: String, summary: String, usage: Option<serde_json::Value>) -> Self {
        self.summary = Some((from, summary, usage));
        self
    }

    pub fn apply(self, session: &mut Session) -> Result<()> {
        let old = session.leaf_id().map(str::to_owned);
        session.branch(self.leaf.as_deref())?;
        if let Some((target, label)) = self.label {
            if let Err(error) = session.append("label", json!({"targetId":target,"label":label})) {
                session.branch(old.as_deref())?;
                return Err(error);
            }
        }
        if let Some((from, summary, usage)) = self.summary {
            let mut entry = json!({"fromId":from,"summary":summary});
            if let Some(usage) = usage { entry["usage"] = usage; }
            if let Err(error) = session.append("branch_summary", entry) {
                session.branch(old.as_deref())?;
                return Err(error);
            }
        }
        Ok(())
    }
}
