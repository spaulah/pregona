//! Keep secrets out of logs and error messages.

/// Query parameters whose values are always redacted.
const SECRET_PARAMS: &[&str] = &[
    "access_token",
    "token",
    "key",
    "api_key",
    "password",
    "secret",
    "client_secret",
];

/// Redact secrets that platforms put in URLs: Telegram bot tokens
/// (`/bot<token>/`), Discord webhook tokens (`/webhooks/<id>/<token>`),
/// user info, and secret query parameters.
pub fn url(raw: &str) -> String {
    let Ok(mut u) = url::Url::parse(raw) else {
        return "<unparseable url>".into();
    };
    if !u.username().is_empty() {
        let _ = u.set_username("REDACTED");
    }
    if u.password().is_some() {
        let _ = u.set_password(Some("REDACTED"));
    }
    let segs: Vec<String> = u
        .path_segments()
        .map(|s| s.map(str::to_string).collect())
        .unwrap_or_default();
    let mut out = Vec::with_capacity(segs.len());
    let mut prev_prev = "";
    let mut prev = "";
    for s in &segs {
        let red = if s.starts_with("bot") && s.contains(':') {
            "botREDACTED".to_string()
        } else if prev_prev == "webhooks" && !prev.is_empty() {
            "REDACTED".to_string()
        } else {
            s.clone()
        };
        out.push(red);
        prev_prev = prev;
        prev = s;
    }
    if !segs.is_empty() {
        u.set_path(&out.join("/"));
    }
    if u.query().is_some() {
        let pairs: Vec<(String, String)> = u
            .query_pairs()
            .map(|(k, v)| {
                let v = if SECRET_PARAMS.contains(&k.to_ascii_lowercase().as_str()) {
                    "REDACTED".to_string()
                } else {
                    v.into_owned()
                };
                (k.into_owned(), v)
            })
            .collect();
        u.query_pairs_mut().clear().extend_pairs(pairs);
    }
    u.to_string()
}

/// Remove any occurrence of the given secret values from `text`.
pub fn scrub(text: &str, secrets: &[&str]) -> String {
    let mut out = text.to_string();
    for s in secrets {
        if s.len() >= 4 {
            out = out.replace(s, "<redacted>");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_platform_urls() {
        assert_eq!(
            url("https://api.telegram.org/bot123456:ABC-def/sendMessage"),
            "https://api.telegram.org/botREDACTED/sendMessage"
        );
        assert_eq!(
            url("https://discord.com/api/webhooks/1234/s3cr3t-token?wait=true"),
            "https://discord.com/api/webhooks/1234/REDACTED?wait=true"
        );
        assert_eq!(
            url("https://graph.threads.net/v1.0/me?access_token=abc&fields=id"),
            "https://graph.threads.net/v1.0/me?access_token=REDACTED&fields=id"
        );
        assert_eq!(
            url("https://u:p@example.com/"),
            "https://REDACTED:REDACTED@example.com/"
        );
    }

    #[test]
    fn scrubs_values() {
        assert_eq!(
            scrub("token abcd1234 leaked", &["abcd1234"]),
            "token <redacted> leaked"
        );
    }
}
