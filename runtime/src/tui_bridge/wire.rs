use crate::Result;
use serde_json::Value;

pub fn encode(packet: &Value) -> Result<Vec<u8>> {
    let mut encoded = serde_json::to_vec(packet)?;
    encoded.push(b'\n');
    Ok(encoded)
}
