use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;

static LIMIT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
    r"(?i)GoUsageLimitError|FreeUsageLimitError|Monthly usage limit reached|available balance|insufficient_quota|out of budget|quota exceeded|billing|non-retryable provider limit|retry classification unavailable|context_length_exceeded|context_window_exceeded|maximum context length|prompt (?:is )?too long"
).expect("constant provider limit pattern")
});
static TRANSIENT: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
    r"(?i)overloaded|rate.?limit|too many requests|\b(?:429|500|502|503|504|520|524)\b|service.?unavailable|server.?error|internal.?error|provider.?returned.?error|exceeded request buffer limit while retrying upstream|network.?error|connection.?error|connection.?refused|connection.?lost|other side closed|fetch failed|getaddrinfo|ENOTFOUND|EAI_AGAIN|upstream.?connect|reset before headers|socket hang up|socket connection was closed|timed? out|timeout|terminated|websocket.?closed|websocket.?error|ended without|(?:stream|SSE|websocket) ended before|http2 request did not get a response|retry delay|you can retry your request|try your request again|please retry your request|ResourceExhausted|retryable provider error|provider stream closed without terminal marker"
).expect("constant transient error pattern")
});

pub fn retryable(message: &str) -> bool {
    let message = &ox_ai::errors::unquoted(message);
    !super::overflow::is_context_error(message) && !LIMIT.is_match(message) && TRANSIENT.is_match(message)
}

pub fn provider(value: &Value, fallback: &str) -> String {
    classify(&value.to_string(), fallback)
}

fn classify(body: &str, fallback: &str) -> String {
    if super::overflow::raw_context_error(body) {
        format!("{fallback} ({})", super::overflow::MARKER)
    } else if LIMIT.is_match(body) {
        format!("{fallback} (non-retryable provider limit)")
    } else if retryable(body) {
        format!("{fallback} (retryable provider error)")
    } else {
        fallback.into()
    }
}

pub fn transport(error: reqwest::Error, fallback: &str) -> String {
    if error.is_timeout() {
        format!("{fallback} (timeout)")
    } else if error.is_connect() || error.is_body() {
        format!("{fallback} (network error)")
    } else {
        let mut detail = error.to_string();
        let mut source = std::error::Error::source(&error);
        while let Some(inner) = source {
            detail = format!("{detail}: {inner}");
            source = inner.source();
        }
        format!("{fallback} ({detail})")
    }
}

pub async fn http_with_settings(mut response: reqwest::Response, settings: super::http_settings::HttpSettings) -> String {
    let status = response.status().as_u16();
    let fallback = format!("provider HTTP status {status}");
    if !matches!(status, 400 | 413 | 422 | 429 | 500 | 502 | 503 | 504 | 520 | 524) {
        return fallback;
    }
    let mut body = Vec::new();
    loop {
        match settings.wait(response.chunk(), "provider error body interrupted").await {
            Ok(Some(chunk)) if body.len() + chunk.len() <= 64 * 1024 => {
                body.extend_from_slice(&chunk)
            }
            Ok(None) => break,
            _ => {
                return format!(
                    "{fallback} (retry classification unavailable: error body unavailable)"
                )
            }
        }
    }
    let body = match serde_json::from_slice::<Value>(&body) {
        Ok(value) => value.to_string(),
        Err(_) => String::from_utf8_lossy(&body).into_owned(),
    };
    if matches!(status, 400 | 413 | 422) && !super::overflow::raw_context_error(&body) {
        fallback
    } else {
        classify(&body, &fallback)
    }
}

