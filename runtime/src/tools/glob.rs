use crate::Result;
use regex::bytes::{Regex, RegexBuilder};
use regex_syntax::hir::{Class, HirKind};

pub fn compile(pattern: &str) -> Result<Regex> {
    if pattern.len() > 16 * 1024 {
        return Err("find pattern exceeds 16 KiB".into());
    }
    let expression = if pattern.is_empty() {
        String::new()
    } else {
        globset::GlobBuilder::new(pattern)
            .literal_separator(true)
            .build()?
            .regex()
            .to_owned()
    };
    let hir = regex_syntax::ParserBuilder::new()
        .utf8(false)
        .build()
        .parse(&expression)?;
    let mut pending = vec![&hir];
    let mut uppercase = false;
    while let Some(node) = pending.pop() {
        match node.kind() {
            HirKind::Literal(value) => {
                uppercase |= match std::str::from_utf8(&value.0) {
                    Ok(text) => text.chars().any(char::is_uppercase),
                    Err(_) => value.0.iter().any(|byte| char::from(*byte).is_uppercase()),
                };
            }
            HirKind::Class(Class::Unicode(value)) => {
                uppercase |= value
                    .iter()
                    .any(|range| range.start().is_uppercase() || range.end().is_uppercase())
            }
            HirKind::Class(Class::Bytes(value)) => {
                uppercase |= value.iter().any(|range| {
                    char::from(range.start()).is_uppercase()
                        || char::from(range.end()).is_uppercase()
                })
            }
            HirKind::Capture(value) => pending.push(&value.sub),
            HirKind::Repetition(value) => pending.push(&value.sub),
            HirKind::Concat(values) | HirKind::Alternation(values) => pending.extend(values),
            _ => {}
        }
    }
    Ok(RegexBuilder::new(&expression)
        .case_insensitive(!uppercase)
        .dot_matches_new_line(true)
        .size_limit(8 * 1024 * 1024)
        .build()?)
}

