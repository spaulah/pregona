//! HTTP plumbing shared by the adapters.

use pregona_core::adapter::SendError;
use pregona_core::http::{describe_error, parse_retry_after};
use pregona_core::redact;
use reqwest::header::HeaderMap;
use std::time::{Duration, Instant};

/// Most bytes of a response body we read.
const MAX_BODY: usize = 1024 * 1024;

#[derive(Debug)]
pub(crate) struct Resp {
    pub status: u16,
    pub headers: HeaderMap,
    pub body: String,
}

impl Resp {
    pub fn json(&self) -> serde_json::Value {
        serde_json::from_str(&self.body).unwrap_or(serde_json::Value::Null)
    }

    pub fn ok(&self) -> bool {
        (200..300).contains(&self.status)
    }
}

/// Send a request and read the body. Logs at debug (`-v`) and trace (`-vv`)
/// with secrets redacted. `secrets` are scrubbed from any error text.
pub(crate) async fn execute(
    rb: reqwest::RequestBuilder,
    secrets: &[&str],
) -> Result<Resp, SendError> {
    let (client, req) = rb.build_split();
    let req = req.map_err(|e| SendError::Permanent {
        status: None,
        message: redact::scrub(&describe_error(e), secrets),
    })?;
    let method = req.method().clone();
    let url = redact::url(req.url().as_str());
    if tracing::enabled!(tracing::Level::TRACE) {
        let headers: Vec<String> = req
            .headers()
            .iter()
            .map(|(k, v)| {
                let shown = if is_sensitive_header(k.as_str()) {
                    "REDACTED".to_string()
                } else {
                    v.to_str().unwrap_or("<binary>").to_string()
                };
                format!("{k}: {shown}")
            })
            .collect();
        tracing::trace!(%method, %url, headers = ?headers, "http request");
    }
    let started = Instant::now();
    let resp = client.execute(req).await.map_err(|e| {
        let before_send = e.is_connect() || e.is_builder();
        let message = redact::scrub(&describe_error(e), secrets);
        if before_send {
            SendError::Transient {
                status: None,
                retry_after: None,
                message,
            }
        } else {
            SendError::Uncertain { message }
        }
    })?;
    let status = resp.status().as_u16();
    let headers = resp.headers().clone();
    let bytes = resp.bytes().await.map_err(|e| SendError::Uncertain {
        message: redact::scrub(&describe_error(e), secrets),
    })?;
    let body = String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_BODY)]).into_owned();
    tracing::debug!(%method, %url, status, elapsed_ms = started.elapsed().as_millis() as u64, "http");
    tracing::trace!(body = %redact::scrub(&truncate(&body, 2000), secrets), "http response body");
    Ok(Resp {
        status,
        headers,
        body,
    })
}

fn is_sensitive_header(name: &str) -> bool {
    let n = name.to_ascii_lowercase();
    n == "authorization"
        || n == "cookie"
        || n.contains("token")
        || n.contains("secret")
        || n.contains("key")
}

pub(crate) fn truncate(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        format!("{}…", s.chars().take(n).collect::<String>())
    }
}

/// How long until a rate limit resets, from the headers platforms use.
pub(crate) fn retry_after(headers: &HeaderMap, body: &serde_json::Value) -> Option<Duration> {
    let h = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    if let Some(d) = h("retry-after").and_then(parse_retry_after) {
        return Some(d);
    }
    // Telegram: parameters.retry_after; Discord: retry_after (float seconds).
    let from_body = body
        .pointer("/parameters/retry_after")
        .or_else(|| body.get("retry_after"))
        .and_then(serde_json::Value::as_f64);
    if let Some(secs) = from_body
        && secs.is_finite()
        && secs >= 0.0
    {
        return Some(Duration::from_secs(secs.ceil() as u64));
    }
    // X: x-rate-limit-reset (epoch seconds). Bluesky: ratelimit-reset (epoch
    // seconds). Mastodon: x-ratelimit-reset (RFC 3339).
    for name in ["x-rate-limit-reset", "ratelimit-reset", "x-ratelimit-reset"] {
        if let Some(v) = h(name) {
            let now = pregona_core::time::now();
            if let Ok(epoch) = v.trim().parse::<i64>() {
                // Small values are "seconds from now", large ones are epochs.
                let secs = if epoch > 1_000_000_000 {
                    epoch - now
                } else {
                    epoch
                };
                return Some(Duration::from_secs(secs.max(1) as u64));
            }
            if let Ok(t) = chrono::DateTime::parse_from_rfc3339(v.trim()) {
                return Some(Duration::from_secs((t.timestamp() - now).max(1) as u64));
            }
        }
    }
    None
}

/// A short, secret-free description of a platform's error body.
pub(crate) fn error_message(resp: &Resp, secrets: &[&str]) -> String {
    let v = resp.json();
    let pick = [
        "/error/message",
        "/description",
        "/message",
        "/error_description",
        "/detail",
        "/errors/0/message",
        "/errors/0/detail",
        "/title",
        "/error",
    ]
    .iter()
    .find_map(|p| v.pointer(p).and_then(|x| x.as_str()).map(str::to_string));
    let raw = pick.unwrap_or_else(|| {
        let b = resp.body.trim();
        if b.is_empty() || b.starts_with('<') {
            reqwest::StatusCode::from_u16(resp.status)
                .ok()
                .and_then(|s| s.canonical_reason())
                .unwrap_or("error")
                .to_string()
        } else {
            b.to_string()
        }
    });
    redact::scrub(&truncate(&raw, 300), secrets)
}

/// Turn a non-2xx response into a [`SendError`].
pub(crate) fn classify(resp: &Resp, secrets: &[&str]) -> SendError {
    let message = error_message(resp, secrets);
    let ra = retry_after(&resp.headers, &resp.json());
    match resp.status {
        429 => SendError::RateLimited {
            status: 429,
            retry_after: ra,
            message,
        },
        408 | 425 | 500..=599 => SendError::Transient {
            status: Some(resp.status),
            retry_after: resp
                .headers
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(parse_retry_after),
            message,
        },
        _ => SendError::Permanent {
            status: Some(resp.status),
            message,
        },
    }
}

/// Check status; return the response for 2xx, a classified error otherwise.
pub(crate) fn expect_ok(resp: Resp, secrets: &[&str]) -> Result<Resp, SendError> {
    if resp.ok() {
        Ok(resp)
    } else {
        Err(classify(&resp, secrets))
    }
}

/// The API base URL without a trailing slash.
pub(crate) fn base(api_base: Option<&str>, default: &str) -> String {
    api_base
        .unwrap_or(default)
        .trim_end_matches('/')
        .to_string()
}

pub(crate) fn bad_config(msg: impl Into<String>) -> pregona_core::CoreError {
    pregona_core::CoreError::Config(msg.into())
}

/// A response that is 2xx but not what we expected. The post may exist.
pub(crate) fn unexpected(what: &str) -> SendError {
    SendError::Uncertain {
        message: format!("unexpected response: {what}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::{HeaderName, HeaderValue};

    fn resp(status: u16, headers: &[(&str, &str)], body: &str) -> Resp {
        let mut h = HeaderMap::new();
        for (k, v) in headers {
            h.insert(
                HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        Resp {
            status,
            headers: h,
            body: body.into(),
        }
    }

    #[test]
    fn classifies() {
        assert!(matches!(
            classify(&resp(429, &[("retry-after", "12")], "{}"), &[]),
            SendError::RateLimited { retry_after: Some(d), .. } if d.as_secs() == 12
        ));
        assert!(matches!(
            classify(&resp(429, &[], r#"{"ok":false,"parameters":{"retry_after":7}}"#), &[]),
            SendError::RateLimited { retry_after: Some(d), .. } if d.as_secs() == 7
        ));
        assert!(matches!(
            classify(&resp(503, &[], ""), &[]),
            SendError::Transient { .. }
        ));
        assert!(matches!(
            classify(&resp(401, &[], r#"{"message":"bad token"}"#), &[]),
            SendError::Permanent {
                status: Some(401),
                ..
            }
        ));
    }

    #[test]
    fn scrubs_secrets_from_messages() {
        let m = error_message(
            &resp(400, &[], r#"{"message":"token sekrit123 invalid"}"#),
            &["sekrit123"],
        );
        assert!(!m.contains("sekrit123"));
    }
}
