use serde_json::{json, Value};
use std::borrow::Cow;

pub fn validate(block: &Value) -> Result<(), String> {
    if block["type"] != "image" {
        return Err("expected image content block".into());
    }
    if !matches!(
        block["mimeType"].as_str(),
        Some("image/png" | "image/jpeg" | "image/webp" | "image/gif")
    ) {
        return Err("unsupported image MIME type".into());
    }
    let data = block["data"].as_str().ok_or("image requires base64 data")?;
    if data.is_empty() || data.len() % 4 != 0 {
        return Err("invalid image base64 length".into());
    }
    let padding = data.bytes().rev().take_while(|byte| *byte == b'=').count();
    if padding > 2
        || !data.as_bytes()[..data.len() - padding]
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/'))
    {
        return Err("invalid image base64 encoding".into());
    }
    let last = data.as_bytes()[data.len() - padding - 1];
    let value = match last {
        b'A'..=b'Z' => last - b'A',
        b'a'..=b'z' => last - b'a' + 26,
        b'0'..=b'9' => last - b'0' + 52,
        b'+' => 62,
        _ => 63,
    };
    if (padding == 2 && value & 15 != 0) || (padding == 1 && value & 3 != 0) {
        return Err("noncanonical image base64 padding".into());
    }
    Ok(())
}

pub fn data_url(block: &Value) -> Result<String, String> {
    validate(block)?;
    Ok(format!(
        "data:{};base64,{}",
        block["mimeType"].as_str().unwrap(),
        block["data"].as_str().unwrap()
    ))
}

pub fn validate_prompt(text: &str, images: &[Value]) -> Result<(), String> {
    if text.trim().is_empty() && images.is_empty() {
        return Err("empty prompt".into());
    }
    for image in images {
        validate(image)?;
    }
    Ok(())
}

pub fn normalize_prompt(text: &str, images: &[Value], model: Option<&Value>) -> Result<Vec<Value>, String> {
    normalize_prompt_cancellable(text, images, model, &std::sync::atomic::AtomicBool::new(false))
}

pub fn normalize_prompt_cancellable(
    text: &str,
    images: &[Value],
    model: Option<&Value>,
    cancel: &std::sync::atomic::AtomicBool,
) -> Result<Vec<Value>, String> {
    let cancelled = || cancel.load(std::sync::atomic::Ordering::Relaxed);
    if cancelled() { return Err("image normalization cancelled".into()); }
    validate_prompt(text, images)?;
    let limits = model.and_then(|model| model.get("inputLimits"))
        .filter(|value| !value.is_null())
        .map(|value| serde_json::from_value::<ox_ai::models::ModelInputLimits>(value.clone())
            .map_err(|error| format!("invalid model inputLimits: {error}")))
        .transpose()?;
    let profile = limits.as_ref().and_then(ox_ai::models::ModelInputLimits::resize);
    let mut normalized = Vec::with_capacity(images.len());
    for image in images {
        let input = ox_ai::types::ImageBlock {
            data: image["data"].as_str().expect("validated data").to_owned().into(),
            mime_type: image["mimeType"].as_str().expect("validated MIME").to_owned(),
        };
        let output = ox_ai::image::normalize_new_with_metadata_cancellable(&input, profile, &cancelled)?;
        let mut image = image.clone();
        image["data"] = json!(output.image.data.as_str());
        image["mimeType"] = json!(output.image.mime_type);
        image.as_object_mut().expect("validated image block").remove("imageGeometry");
        let geometry = output.geometry;
        if geometry.oriented_width != geometry.output_width
            || geometry.oriented_height != geometry.output_height || geometry.orientation != 1 {
            image["imageGeometry"] = json!({"version":1,
                "sourceWidth":geometry.source_width,"sourceHeight":geometry.source_height,
                "orientedWidth":geometry.oriented_width,"orientedHeight":geometry.oriented_height,
                "displayWidth":geometry.output_width,"displayHeight":geometry.output_height,
                "orientation":geometry.orientation});
        }
        normalized.push(image);
    }
    if cancelled() { return Err("image normalization cancelled".into()); }
    Ok(normalized)
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImageGeometry {
    version: u8,
    source_width: u32,
    source_height: u32,
    oriented_width: u32,
    oriented_height: u32,
    display_width: u32,
    display_height: u32,
    orientation: u8,
}

pub fn coordinate_hint(image: &Value) -> Option<String> {
    if image["type"] != "image" { return None; }
    let geometry: ImageGeometry = serde_json::from_value(image.get("imageGeometry")?.clone()).ok()?;
    let ImageGeometry { version, source_width, source_height, oriented_width, oriented_height,
        display_width, display_height, orientation } = geometry;
    if version != 1 || !(1..=8).contains(&orientation)
        || [source_width, source_height, oriented_width, oriented_height, display_width, display_height]
            .into_iter().any(|dimension| dimension == 0 || dimension > 32_768)
        || u64::from(source_width) * u64::from(source_height) > 32 * 1024 * 1024
        || display_width > oriented_width || display_height > oriented_height {
        return None;
    }
    let expected_oriented = if orientation >= 5 { (source_height, source_width) } else { (source_width, source_height) };
    if (oriented_width, oriented_height) != expected_oriented
        || (display_width == oriented_width && display_height == oriented_height && orientation == 1) {
        return None;
    }
    Some(format!("Image coordinates for the following image: displayed {display_width}x{display_height}; original orientation-corrected image {oriented_width}x{oriented_height}. Convert displayed coordinates to original orientation-corrected coordinates using x_original = x_display * {oriented_width}/{display_width}, y_original = y_display * {oriented_height}/{display_height}. Raw encoded image {source_width}x{source_height}, EXIF orientation {orientation}; these are not raw encoded pixel coordinates."))
}

pub fn project_coordinate_hints(messages: &[Value], relocate_tool_images: bool) -> Result<Cow<'_, [Value]>, String> {
    if !messages.iter().any(|message| message["content"].as_array().is_some_and(|content|
        content.iter().any(|block| coordinate_hint(block).is_some()))) {
        return Ok(Cow::Borrowed(messages));
    }
    let mut projected = if relocate_tool_images {
        project_tool_result_images(messages)?.into_owned()
    } else { messages.to_vec() };
    for message in &mut projected {
        let Some(content) = message["content"].as_array_mut() else { continue };
        let mut blocks = Vec::with_capacity(content.len());
        for mut block in std::mem::take(content) {
            if let Some(hint) = coordinate_hint(&block) {
                blocks.push(json!({"type":"text","text":hint}));
                block.as_object_mut().expect("image object").remove("imageGeometry");
            }
            blocks.push(block);
        }
        *content = blocks;
    }
    Ok(Cow::Owned(projected))
}

pub fn validate_tool_result(content: &Value) -> Result<(), String> {
    let Some(blocks) = content.as_array() else {
        return Ok(());
    };
    let mut text = String::new();
    let mut images = Vec::new();
    for block in blocks {
        match block["type"].as_str() {
            Some("text") => text.push_str(block["text"].as_str().ok_or("invalid text block")?),
            Some("image") => images.push(block.clone()),
            _ => {}
        }
    }
    if images.is_empty() {
        return Ok(());
    }
    validate_prompt(&text, &images)
}

pub fn project_tool_result_images(messages: &[Value]) -> Result<Cow<'_, [Value]>, String> {
    let has_images = messages.iter().any(|message| {
        message["role"] == "toolResult"
            && message["content"]
                .as_array()
                .is_some_and(|content| content.iter().any(|block| block["type"] == "image"))
    });
    if !has_images {
        return Ok(Cow::Borrowed(messages));
    }

    let mut projected = Vec::with_capacity(messages.len() + 1);
    let mut index = 0;
    while index < messages.len() {
        if messages[index]["role"] != "toolResult" {
            projected.push(messages[index].clone());
            index += 1;
            continue;
        }

        let mut group_projections = Vec::new();
        while index < messages.len() && messages[index]["role"] == "toolResult" {
            let message = &messages[index];
            let mut images = Vec::new();
            if message["content"].as_str().is_none() {
                let content = message["content"]
                    .as_array()
                    .ok_or("tool result lacks content")?;
                let mut provider_content = Vec::new();
                for block in content {
                    match block["type"].as_str() {
                        Some("text") => {
                            block["text"].as_str().ok_or("invalid text block")?;
                            provider_content.push(block.clone());
                        }
                        Some("image") => images.push(block.clone()),
                        _ => provider_content.push(block.clone()),
                    }
                }
                if !images.is_empty() {
                    validate_tool_result(&message["content"])?;
                    let call_id = message["toolCallId"]
                        .as_str()
                        .ok_or("missing tool result ID")?;
                    let mut projection_content = vec![json!({
                        "type": "text",
                        "text": format!("Images returned by tool result {call_id}:")
                    })];
                    projection_content.extend(images);
                    group_projections.push(json!({"role":"user","content":projection_content}));
                    let mut provider_message = message.clone();
                    provider_message["content"] = provider_content.into();
                    projected.push(provider_message);
                    index += 1;
                    continue;
                }
            }
            projected.push(message.clone());
            index += 1;
        }
        projected.extend(group_projections);
    }
    Ok(Cow::Owned(projected))
}
