use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Default, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Files {
    pub read_files: Vec<String>,
    pub modified_files: Vec<String>,
}

impl Files {
    pub fn collect<'a>(
        previous: Option<&Value>,
        messages: impl Iterator<Item = &'a Value>,
    ) -> Self {
        let mut read = BTreeSet::new();
        let mut modified = BTreeSet::new();
        if let Some(entry) = previous.filter(|entry| entry["fromHook"] != true) {
            for (field, target) in [("readFiles", &mut read), ("modifiedFiles", &mut modified)] {
                for path in entry["details"][field]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                {
                    target.insert(path.to_owned());
                }
            }
        }
        for message in messages.filter(|message| message["role"] == "assistant") {
            for block in message["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|block| block["type"] == "toolCall")
            {
                let Some(path) = block["arguments"]["path"]
                    .as_str()
                    .filter(|path| !path.is_empty())
                else {
                    continue;
                };
                match block["name"].as_str() {
                    Some("read") => {
                        read.insert(path.into());
                    }
                    Some("write" | "edit") => {
                        modified.insert(path.into());
                    }
                    _ => {}
                }
            }
        }
        let mut read_files: Vec<_> = read.difference(&modified).cloned().collect();
        let mut modified_files: Vec<_> = modified.into_iter().collect();
        read_files.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
        modified_files.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
        Self {
            read_files,
            modified_files,
        }
    }

    pub fn suffix(&self) -> String {
        let mut sections = Vec::new();
        if !self.read_files.is_empty() {
            sections.push(format!(
                "<read-files>\n{}\n</read-files>",
                self.read_files.join("\n")
            ));
        }
        if !self.modified_files.is_empty() {
            sections.push(format!(
                "<modified-files>\n{}\n</modified-files>",
                self.modified_files.join("\n")
            ));
        }
        if sections.is_empty() {
            String::new()
        } else {
            format!("\n\n{}", sections.join("\n\n"))
        }
    }
}
