//! Bluesky (AT Protocol).

use crate::common::{base, execute, expect_ok, unexpected};
use crate::opengraph;
use async_trait::async_trait;
use pregona_core::Platform;
use pregona_core::adapter::{Adapter, Lookup, OutgoingPost, Posted, SendError};
use pregona_core::config::ResolvedTarget;
use pregona_core::text::url_spans;
use serde_json::{Value, json};
use tokio::sync::Mutex;

pub const DEFAULT_SERVICE: &str = "https://bsky.social";

#[derive(Clone)]
struct Session {
    access_jwt: String,
    did: String,
    handle: String,
}

pub struct Bluesky {
    client: reqwest::Client,
    service: String,
    handle: String,
    password: String,
    card: bool,
    session: Mutex<Option<Session>>,
    /// Fixed `createdAt` for snapshot tests.
    fixed_time: Option<String>,
}

impl Bluesky {
    pub fn new(
        client: reqwest::Client,
        service: &str,
        handle: &str,
        password: &str,
        card: bool,
    ) -> Self {
        Bluesky {
            client,
            service: base(Some(service), DEFAULT_SERVICE),
            handle: handle.trim_start_matches('@').to_string(),
            password: password.to_string(),
            card,
            session: Mutex::new(None),
            fixed_time: None,
        }
    }

    pub fn from_target(client: reqwest::Client, t: &ResolvedTarget) -> pregona_core::Result<Self> {
        let service = t
            .api_base
            .as_deref()
            .or(t.get("service"))
            .unwrap_or(DEFAULT_SERVICE);
        Ok(Self::new(
            client,
            service,
            t.require("handle")?,
            t.require("password")?,
            t.card,
        ))
    }

    /// Use a fixed `createdAt` (tests).
    pub fn with_fixed_time(mut self, t: &str) -> Self {
        self.fixed_time = Some(t.to_string());
        self
    }

    fn xrpc(&self, method: &str) -> String {
        format!("{}/xrpc/{method}", self.service)
    }

    fn secrets(&self) -> [&str; 1] {
        [self.password.as_str()]
    }

    async fn create_session(&self) -> Result<Session, SendError> {
        let rb = self
            .client
            .post(self.xrpc("com.atproto.server.createSession"))
            .json(&json!({ "identifier": self.handle, "password": self.password }));
        let r = expect_ok(execute(rb, &self.secrets()).await?, &self.secrets())?;
        let v = r.json();
        let get = |k: &str| v.get(k).and_then(|x| x.as_str()).map(str::to_string);
        match (get("accessJwt"), get("did")) {
            (Some(access_jwt), Some(did)) => Ok(Session {
                access_jwt,
                did,
                handle: get("handle").unwrap_or_else(|| self.handle.clone()),
            }),
            _ => Err(SendError::Permanent {
                status: Some(r.status),
                message: "Bluesky createSession returned no token".into(),
            }),
        }
    }

    async fn session(&self) -> Result<Session, SendError> {
        let mut guard = self.session.lock().await;
        if let Some(s) = guard.as_ref() {
            return Ok(s.clone());
        }
        let s = self.create_session().await?;
        *guard = Some(s.clone());
        Ok(s)
    }

    async fn drop_session(&self) {
        *self.session.lock().await = None;
    }

    /// Run an authenticated call, renewing the session once if it expired.
    async fn authed<F>(&self, make: F) -> Result<crate::common::Resp, SendError>
    where
        F: Fn(&Session) -> reqwest::RequestBuilder,
    {
        for attempt in 0..2 {
            let s = self.session().await?;
            let secrets = [self.password.as_str(), s.access_jwt.as_str()];
            let r = execute(make(&s).bearer_auth(&s.access_jwt), &secrets).await?;
            let expired = matches!(r.status, 400 | 401)
                && matches!(
                    r.json().get("error").and_then(|e| e.as_str()),
                    Some("ExpiredToken") | Some("InvalidToken") | Some("AuthenticationRequired")
                );
            if expired && attempt == 0 {
                self.drop_session().await;
                continue;
            }
            return expect_ok(r, &secrets);
        }
        Err(unexpected("Bluesky session could not be renewed"))
    }

    async fn upload_thumb(&self, image_url: &str) -> Option<Value> {
        let (bytes, mime) = opengraph::fetch_image(&self.client, image_url).await?;
        let r = self
            .authed(|_| {
                self.client
                    .post(self.xrpc("com.atproto.repo.uploadBlob"))
                    .header(reqwest::header::CONTENT_TYPE, mime.clone())
                    .body(bytes.clone())
            })
            .await
            .ok()?;
        r.json().get("blob").cloned()
    }

    /// The `app.bsky.embed.external` card for a link, or `None`.
    async fn card_embed(&self, post: &OutgoingPost) -> Option<Value> {
        let link = post.link.as_deref()?;
        let og = opengraph::fetch(&self.client, link)
            .await
            .unwrap_or_default();
        let title = og.title.unwrap_or_else(|| post.title.clone());
        let description = og.description.unwrap_or_else(|| post.summary.clone());
        let image = og.image.or_else(|| post.image_url.clone());
        let mut external = json!({
            "uri": link,
            "title": pregona_core::template::truncate_graphemes(&title, 300),
            "description": pregona_core::template::truncate_graphemes(&description, 1000),
        });
        if let Some(img) = image
            && let Some(blob) = self.upload_thumb(&img).await
        {
            external["thumb"] = blob;
        }
        Some(json!({ "$type": "app.bsky.embed.external", "external": external }))
    }

    /// The post record. Public for snapshot tests.
    pub fn record(&self, text: &str, embed: Option<Value>) -> Value {
        let created_at = self.fixed_time.clone().unwrap_or_else(|| {
            chrono::Utc::now()
                .format("%Y-%m-%dT%H:%M:%S%.3fZ")
                .to_string()
        });
        let mut record = json!({
            "$type": "app.bsky.feed.post",
            "text": text,
            "createdAt": created_at,
        });
        let facets = facets(text);
        if !facets.is_empty() {
            record["facets"] = Value::Array(facets);
        }
        if let Some(e) = embed {
            record["embed"] = e;
        }
        record
    }
}

/// Rich-text facets for links and hashtags. Offsets are UTF-8 byte offsets.
pub fn facets(text: &str) -> Vec<Value> {
    let mut out = Vec::new();
    for (start, end) in url_spans(text) {
        out.push(json!({
            "index": { "byteStart": start, "byteEnd": end },
            "features": [{ "$type": "app.bsky.richtext.facet#link", "uri": &text[start..end] }],
        }));
    }
    for (start, end, tag) in hashtags(text) {
        out.push(json!({
            "index": { "byteStart": start, "byteEnd": end },
            "features": [{ "$type": "app.bsky.richtext.facet#tag", "tag": tag }],
        }));
    }
    out.sort_by_key(|f| {
        f.pointer("/index/byteStart")
            .and_then(Value::as_u64)
            .unwrap_or(0)
    });
    out
}

/// `#tags` at the start of the text or after whitespace, not all digits.
fn hashtags(text: &str) -> Vec<(usize, usize, String)> {
    let mut out = Vec::new();
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < text.len() {
        let at_boundary = i == 0
            || text[..i]
                .chars()
                .next_back()
                .is_some_and(char::is_whitespace);
        if bytes[i] == b'#' && at_boundary {
            let rest = &text[i + 1..];
            let len: usize = rest
                .char_indices()
                .take_while(|(_, c)| c.is_alphanumeric() || *c == '_')
                .map(|(_, c)| c.len_utf8())
                .sum();
            let tag = &rest[..len];
            if !tag.is_empty()
                && !tag.chars().all(|c| c.is_ascii_digit())
                && tag.chars().count() <= 64
            {
                out.push((i, i + 1 + len, tag.to_string()));
            }
            i += 1 + len;
            continue;
        }
        i += text[i..].chars().next().map_or(1, char::len_utf8);
    }
    out
}

/// `at://did/app.bsky.feed.post/rkey` → `https://bsky.app/profile/handle/post/rkey`
fn web_url(uri: &str, handle: &str) -> Option<String> {
    let rkey = uri.rsplit('/').next()?;
    Some(format!("https://bsky.app/profile/{handle}/post/{rkey}"))
}

fn post_mentions_link(post: &Value, link: &str) -> bool {
    let rec = &post["record"];
    if rec["text"].as_str().is_some_and(|t| t.contains(link)) {
        return true;
    }
    if rec.pointer("/embed/external/uri").and_then(Value::as_str) == Some(link) {
        return true;
    }
    rec["facets"].as_array().is_some_and(|fs| {
        fs.iter().any(|f| {
            f["features"]
                .as_array()
                .is_some_and(|feat| feat.iter().any(|x| x["uri"].as_str() == Some(link)))
        })
    })
}

#[async_trait]
impl Adapter for Bluesky {
    fn platform(&self) -> Platform {
        Platform::Bluesky
    }

    async fn check_auth(&self) -> Result<String, SendError> {
        self.drop_session().await;
        let s = self.session().await?;
        Ok(format!("@{} ({})", s.handle, s.did))
    }

    async fn post(&self, post: &OutgoingPost) -> Result<Posted, SendError> {
        let embed = if self.card {
            self.card_embed(post).await
        } else {
            None
        };
        let record = self.record(&post.text, embed);
        let r = self
            .authed(|s| {
                self.client
                    .post(self.xrpc("com.atproto.repo.createRecord"))
                    .json(&json!({ "repo": s.did, "collection": "app.bsky.feed.post", "record": record }))
            })
            .await?;
        let v = r.json();
        let uri = v
            .get("uri")
            .and_then(|u| u.as_str())
            .ok_or_else(|| unexpected("Bluesky response has no uri"))?;
        let handle = self
            .session()
            .await
            .map(|s| s.handle)
            .unwrap_or_else(|_| self.handle.clone());
        Ok(Posted {
            remote_id: uri.to_string(),
            url: web_url(uri, &handle),
            http_status: r.status,
        })
    }

    async fn find_existing(&self, link: &str, _key: &str) -> Result<Lookup, SendError> {
        if link.is_empty() {
            return Ok(Lookup::Unsupported);
        }
        let r = self
            .authed(|s| {
                self.client
                    .get(self.xrpc("app.bsky.feed.getAuthorFeed"))
                    .query(&[
                        ("actor", s.did.as_str()),
                        ("limit", "30"),
                        ("filter", "posts_no_replies"),
                    ])
            })
            .await?;
        let v = r.json();
        let handle = self
            .session()
            .await
            .map(|s| s.handle)
            .unwrap_or_else(|_| self.handle.clone());
        for item in v["feed"].as_array().into_iter().flatten() {
            let post = &item["post"];
            if post_mentions_link(post, link)
                && let Some(uri) = post["uri"].as_str()
            {
                return Ok(Lookup::Found {
                    remote_id: uri.to_string(),
                    url: web_url(uri, &handle),
                });
            }
        }
        Ok(Lookup::NotFound)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn facet_offsets_are_utf8_bytes() {
        let text = "Café ☕ news #Local https://example.com/a #2026 #Ünïcode";
        let f = facets(text);
        insta::assert_json_snapshot!("facets", f);
        // Each facet covers exactly the expected slice.
        for facet in &f {
            let s = facet["index"]["byteStart"].as_u64().unwrap() as usize;
            let e = facet["index"]["byteEnd"].as_u64().unwrap() as usize;
            let slice = &text[s..e];
            assert!(
                slice.starts_with('#') || slice.starts_with("https://"),
                "{slice}"
            );
        }
    }

    #[test]
    fn tag_must_follow_whitespace() {
        assert!(hashtags("a#b").is_empty());
        assert_eq!(hashtags("#a b #c").len(), 2);
    }
}
