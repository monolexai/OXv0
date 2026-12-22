use crate::Result;
use std::path::{Component, Path, PathBuf};

pub fn resolve(input: &str, cwd: &Path) -> Result<PathBuf> {
    let normalized: String = input
        .chars()
        .map(|ch| match ch {
            '\u{a0}' | '\u{2000}'..='\u{200a}' | '\u{202f}' | '\u{205f}' | '\u{3000}' => ' ',
            _ => ch,
        })
        .collect();
    let input = normalized.strip_prefix('@').unwrap_or(&normalized);
    let path = if input == "~" || input.starts_with("~/") {
        ox_protocol::paths::home_directory().ok_or("HOME or USERPROFILE required for home-relative paths")?.join(input.strip_prefix("~/").unwrap_or(""))
    } else if input.starts_with("file://") {
        let url = reqwest::Url::parse(input)?;
        if url
            .path()
            .as_bytes()
            .windows(3)
            .any(|bytes| bytes.eq_ignore_ascii_case(b"%2f"))
        {
            return Err("File URL path must not include encoded / characters".into());
        }
        url.to_file_path().map_err(|_| "invalid local file URL")?
    } else {
        cwd.join(input)
    };
    let mut resolved = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                resolved.pop();
            }
            other => resolved.push(other.as_os_str()),
        }
    }
    Ok(resolved)
}

pub fn resolve_read(input: &str, cwd: &Path) -> Result<PathBuf> {
    let resolved = resolve(input, cwd)?;
    if resolved.exists() {
        return Ok(resolved);
    }
    let Some(text) = resolved.to_str() else {
        return Ok(resolved);
    };
    let mut am_pm = String::with_capacity(text.len());
    for (index, ch) in text.char_indices() {
        let rest = &text[index..];
        let marker = rest
            .get(..4)
            .is_some_and(|s| s.eq_ignore_ascii_case(" AM.") || s.eq_ignore_ascii_case(" PM."));
        am_pm.push(if marker { '\u{202f}' } else { ch });
    }
    let nfd = icu_normalizer::DecomposingNormalizer::new_nfd()
        .normalize(text)
        .into_owned();
    for variant in [
        am_pm,
        nfd.clone(),
        text.replace('\'', "’"),
        nfd.replace('\'', "’"),
    ] {
        let variant = PathBuf::from(variant);
        if variant != resolved && variant.exists() {
            return Ok(variant);
        }
    }
    Ok(resolved)
}

