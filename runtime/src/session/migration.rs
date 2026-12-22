use crate::Result;
use serde_json::{json, Value};

pub fn version(header: &Value) -> Result<u64> {
    match header.get("version") {
        None | Some(Value::Null) => Ok(1),
        Some(value) => value.as_u64().ok_or_else(|| "invalid session version".into()),
    }
}

pub fn upgrade(rows: &mut [Value]) -> Result<()> {
    let header = rows.first().ok_or("missing session header")?;
    if header["type"] != "session" { return Err("missing session header".into()); }
    let version = version(header)?;
    if !(1..=3).contains(&version) { return Err("unsupported session version".into()); }
    if version == 3 { return Ok(()); }
    if version == 1 {
        let mut parent = Value::Null;
        for entry in rows.iter_mut().skip(1) {
            if !entry.is_object() || entry["type"] == "session" { continue; }
            let id = json!(uuid::Uuid::new_v4().to_string());
            entry["id"] = id.clone();
            entry["parentId"] = parent;
            parent = id;
        }
        for index in 1..rows.len() {
            if rows[index]["type"] != "compaction" { continue; }
            if let Some(kept) = rows[index].get("firstKeptEntryIndex") {
                let Some(kept) = kept.as_u64().and_then(|value| usize::try_from(value).ok())
                    .filter(|kept| *kept > 0 && *kept < index) else { continue; };
                rows[index]["firstKeptEntryId"] = rows[kept]["id"].clone();
                rows[index].as_object_mut().unwrap().remove("firstKeptEntryIndex");
            }
        }
    }
    for entry in rows.iter_mut().skip(1) {
        if entry["type"] == "message" && entry["message"]["role"] == "hookMessage" {
            entry["message"]["role"] = json!("custom");
        }
    }
    rows[0]["version"] = json!(3);
    if rows[0].get("cwd").is_none() { rows[0]["cwd"] = json!(""); }
    Ok(())
}
