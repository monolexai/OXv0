use crate::Result;
use serde_json::{json, Value};

#[derive(Default)]
pub struct Output {
    lines: Vec<String>,
    bytes: usize,
    shortened: bool,
}

impl Output {
    pub fn matches(
        &mut self,
        path: &str,
        source: &[u8],
        hits: &[(usize, String)],
        context: usize,
    ) -> Result<()> {
        let normalized = if context > 0 {
            String::from_utf8_lossy(source)
                .replace("\r\n", "\n")
                .replace('\r', "\n")
        } else {
            String::new()
        };
        let lines: Vec<_> = normalized.split('\n').collect();
        for (number, matched) in hits {
            if context == 0 {
                let sanitized = matched.replace("\r\n", "\n").replace('\r', "");
                self.line(
                    path,
                    *number,
                    sanitized.strip_suffix('\n').unwrap_or(&sanitized),
                    true,
                )?;
            } else {
                let start = number.saturating_sub(context).max(1);
                let end = (number + context).min(lines.len());
                for current in start..=end {
                    self.line(path, current, lines[current - 1], current == *number)?;
                }
            }
        }
        Ok(())
    }

    fn line(&mut self, path: &str, number: usize, text: &str, matched: bool) -> Result<()> {
        let (text, shortened) = shorten(text);
        self.shortened |= shortened;
        let line = if matched {
            format!("{path}:{number}: {text}")
        } else {
            format!("{path}-{number}- {text}")
        };
        self.bytes += line.len() + 1;
        if self.bytes > 8 * 1024 * 1024 {
            return Err("grep formatted output exceeds 8 MiB; reduce context or limit".into());
        }
        self.lines.push(line);
        Ok(())
    }

    pub fn finish(self, count: usize, limit: usize) -> (String, Value) {
        if count == 0 {
            return ("No matches found".into(), Value::Null);
        }
        let (mut output, truncation) = super::truncate::head_bytes(&self.lines.join("\n"));
        let mut details = json!({});
        let mut notices = Vec::new();
        if count >= limit {
            details["matchLimitReached"] = json!(limit);
            notices.push(format!(
                "{limit} matches limit reached. Use limit={} for more, or refine pattern",
                limit * 2
            ));
        }
        if let Some(truncation) = truncation {
            details["truncation"] = truncation;
            notices.push("50.0KB limit reached".into());
        }
        if self.shortened {
            details["linesTruncated"] = json!(true);
            notices
                .push("Some lines truncated to 500 chars. Use read tool to see full lines".into());
        }
        if !notices.is_empty() {
            output.push_str(&format!("\n\n[{}]", notices.join(". ")));
        }
        if details.as_object().unwrap().is_empty() {
            details = Value::Null;
        }
        (output, details)
    }
}

fn shorten(text: &str) -> (String, bool) {
    let mut units = text.encode_utf16();
    let prefix: Vec<_> = units.by_ref().take(500).collect();
    if units.next().is_none() {
        return (text.into(), false);
    }
    (String::from_utf16_lossy(&prefix) + "... [truncated]", true)
}

