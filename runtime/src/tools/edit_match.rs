use crate::Result;
use serde_json::Value;
use tokio::sync::watch;

#[derive(Debug)]
pub struct Edited {
    pub text: String,
    pub first_line: usize,
    pub fuzzy: bool,
}

struct Edit {
    old: String,
    fuzzy: String,
    new: String,
}
struct Match<'a> {
    start: usize,
    end: usize,
    new: &'a str,
}

pub fn lf(text: &str) -> String {
    text.replace("\r\n", "\n").replace('\r', "\n")
}

pub fn normalize(text: &str) -> String {
    let normalizer = icu_normalizer::ComposingNormalizerBorrowed::new_nfkc();
    let normalized: String = normalizer.normalize_iter(text.chars()).collect();
    let mut output = String::with_capacity(normalized.len());
    for (index, line) in normalized.split('\n').enumerate() {
        if index > 0 {
            output.push('\n');
        }
        output.extend(line.trim_end_matches(js_space).chars().map(|ch| match ch {
            '\u{2018}'..='\u{201b}' => '\'',
            '\u{201c}'..='\u{201f}' => '"',
            '\u{2010}'..='\u{2015}' | '\u{2212}' => '-',
            '\u{00a0}' | '\u{2002}'..='\u{200a}' | '\u{202f}' | '\u{205f}' | '\u{3000}' => ' ',
            _ => ch,
        }));
    }
    output
}

fn js_space(ch: char) -> bool {
    matches!(ch, '\u{0009}'..='\u{000d}' | ' ' | '\u{00a0}' | '\u{1680}' |
        '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' |
        '\u{205f}' | '\u{3000}' | '\u{feff}')
}

fn cancelled(cancel: &watch::Receiver<bool>) -> Result<()> {
    if *cancel.borrow() {
        Err("tool execution aborted".into())
    } else {
        Ok(())
    }
}

fn unique(source: &str, pattern: &str) -> Result<Option<usize>> {
    if pattern.is_empty() {
        return Err("fuzzy oldText must not normalize to empty".into());
    }
    let Some(start) = source.find(pattern) else {
        return Ok(None);
    };
    let next = start + source[start..].chars().next().unwrap().len_utf8();
    if source[next..].contains(pattern) {
        return Err("oldText is not unique in the original file".into());
    }
    Ok(Some(start))
}

pub fn apply(source: &str, edits: &[Value], cancel: &watch::Receiver<bool>) -> Result<Edited> {
    if edits.is_empty() {
        return Err("edits must not be empty".into());
    }
    cancelled(cancel)?;
    let fuzzy_source = normalize(source);
    let mut prepared = Vec::new();
    for edit in edits {
        cancelled(cancel)?;
        let old = lf(edit["oldText"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("oldText must not be empty")?);
        let new = lf(edit["newText"].as_str().ok_or("newText must be a string")?);
        prepared.push(Edit {
            fuzzy: normalize(&old),
            old,
            new,
        });
    }
    let fuzzy = prepared.iter().any(|edit| {
        !source.contains(&edit.old) && !edit.fuzzy.is_empty() && fuzzy_source.contains(&edit.fuzzy)
    });
    let base = if fuzzy { &fuzzy_source } else { source };
    let mut matches = Vec::new();
    for edit in &prepared {
        cancelled(cancel)?;
        if !edit.fuzzy.is_empty() {
            unique(&fuzzy_source, &edit.fuzzy)?;
        }
        let (start, length) = if let Some(start) = unique(base, &edit.old)? {
            (start, edit.old.len())
        } else if fuzzy {
            (
                unique(base, &edit.fuzzy)?.ok_or("oldText not found")?,
                edit.fuzzy.len(),
            )
        } else {
            return Err("oldText not found".into());
        };
        matches.push(Match {
            start,
            end: start + length,
            new: &edit.new,
        });
    }
    matches.sort_by_key(|edit| edit.start);
    if matches.windows(2).any(|pair| pair[0].end > pair[1].start) {
        return Err("edits overlap in the original file".into());
    }
    let first_line = base[..matches[0].start]
        .bytes()
        .filter(|byte| *byte == b'\n')
        .count()
        + 1;
    let text = if fuzzy {
        preserve_lines(source, base, &matches)?
    } else {
        replace(base, &matches, 0)
    };
    if text == source {
        return Err("No changes made: replacements produced identical content".into());
    }
    cancelled(cancel)?;
    Ok(Edited {
        text,
        first_line,
        fuzzy,
    })
}

fn replace(source: &str, matches: &[Match<'_>], offset: usize) -> String {
    let mut output = String::new();
    let mut cursor = 0;
    for edit in matches {
        output.push_str(&source[cursor..edit.start - offset]);
        output.push_str(edit.new);
        cursor = edit.end - offset;
    }
    output.push_str(&source[cursor..]);
    output
}

fn preserve_lines(original: &str, base: &str, matches: &[Match<'_>]) -> Result<String> {
    let original_lines: Vec<_> = original.split_inclusive('\n').collect();
    let mut offset = 0;
    let spans: Vec<_> = base
        .split_inclusive('\n')
        .map(|line| {
            let start = offset;
            offset += line.len();
            (start, offset)
        })
        .collect();
    if original_lines.len() != spans.len() {
        return Err("normalization changed line count".into());
    }
    let mut groups: Vec<(usize, usize, usize, usize)> = Vec::new();
    for (index, edit) in matches.iter().enumerate() {
        let start = spans
            .iter()
            .position(|(start, end)| edit.start >= *start && edit.start < *end)
            .ok_or("replacement outside base content")?;
        let end = spans
            .iter()
            .position(|(_, end)| *end >= edit.end)
            .ok_or("replacement outside base content")?
            + 1;
        if let Some(group) = groups.last_mut().filter(|group| start < group.1) {
            group.1 = group.1.max(end);
            group.3 = index + 1;
        } else {
            groups.push((start, end, index, index + 1));
        }
    }
    let mut output = String::new();
    let mut cursor = 0;
    for (start, end, first, last) in groups {
        for line in &original_lines[cursor..start] {
            output.push_str(line);
        }
        let from = spans[start].0;
        output.push_str(&replace(&base[from..spans[end - 1].1], &matches[first..last], from));
        cursor = end;
    }
    for line in &original_lines[cursor..] {
        output.push_str(line);
    }
    Ok(output)
}
