use serde_json::{json, Value};
pub const MAX_BYTES: usize = 50 * 1024;

pub fn head_bytes(raw: &str) -> (String, Option<Value>) {
    if raw.len() <= MAX_BYTES {
        return (raw.into(), None);
    }
    let lines: Vec<_> = raw.split_terminator('\n').collect();
    let mut output = String::new();
    let mut count = 0;
    for line in &lines {
        if output.len() + line.len() + usize::from(count > 0) > MAX_BYTES {
            break;
        }
        if count > 0 {
            output.push('\n');
        }
        output.push_str(line);
        count += 1;
    }
    let details = json!({"content":output,"truncated":true,"truncatedBy":"bytes",
        "totalLines":lines.len(),"totalBytes":raw.len(),"outputLines":count,"outputBytes":output.len(),
        "lastLinePartial":false,"firstLineExceedsLimit":lines.first().is_some_and(|line| line.len() > MAX_BYTES),
        "maxLines":9007199254740991u64,"maxBytes":MAX_BYTES});
    (output, Some(details))
}
