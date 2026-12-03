//! Mastodon (and compatible servers).

use crate::common::{base, execute, expect_ok, unexpected};
use async_trait::async_trait;
use pregona_core::Platform;
use pregona_core::adapter::{Adapter, Lookup, OutgoingPost, Posted, SendError};
use pregona_core::config::ResolvedTarget;
use serde_json::json;

pub struct Mastodon {
    client: reqwest::Client,
    instance: String,
    token: String,
    visibility: Option<String>,
}

impl Mastodon {
    pub fn new(
        client: reqwest::Client,
        instance: &str,
        token: &str,
        visibility: Option<&str>,
    ) -> Self {
        Mastodon {
            client,
            instance: base(Some(instance), instance),
            token: token.to_string(),
            visibility: visibility.map(str::to_string),
        }
    }

    pub fn from_target(client: reqwest::Client, t: &ResolvedTarget) -> pregona_core::Result<Self> {
        let instance = t.api_base.as_deref().unwrap_or(t.require("instance")?);
        Ok(Self::new(
            client,
            instance,
            t.require("token")?,
            t.get("visibility"),
        ))
    }

    pub fn request_body(&self, post: &OutgoingPost) -> serde_json::Value {
        let mut body = json!({ "status": post.text });
        if let Some(v) = &self.visibility {
            body["visibility"] = json!(v);
        }
        body
    }
}

#[async_trait]
impl Adapter for Mastodon {
    fn platform(&self) -> Platform {
        Platform::Mastodon
    }

    async fn check_auth(&self) -> Result<String, SendError> {
        let secrets = [self.token.as_str()];
        let rb = self
            .client
            .get(format!(
                "{}/api/v1/accounts/verify_credentials",
                self.instance
            ))
            .bearer_auth(&self.token);
        let r = expect_ok(execute(rb, &secrets).await?, &secrets)?;
        let acct = r
            .json()
            .get("acct")
            .and_then(|a| a.as_str())
            .unwrap_or("?")
            .to_string();
        Ok(format!("@{acct}"))
    }

    async fn post(&self, post: &OutgoingPost) -> Result<Posted, SendError> {
        let secrets = [self.token.as_str()];
        let rb = self
            .client
            .post(format!("{}/api/v1/statuses", self.instance))
            .bearer_auth(&self.token)
            // Mastodon returns the original status for a repeated key, so a
            // resend after an interrupted request cannot double-post.
            .header("Idempotency-Key", &post.idempotency_key)
            .json(&self.request_body(post));
        let r = expect_ok(execute(rb, &secrets).await?, &secrets)?;
        let v = r.json();
        let id = v
            .get("id")
            .and_then(|i| i.as_str())
            .ok_or_else(|| unexpected("Mastodon response has no status id"))?;
        Ok(Posted {
            remote_id: id.to_string(),
            url: v.get("url").and_then(|u| u.as_str()).map(str::to_string),
            http_status: r.status,
        })
    }

    async fn find_existing(&self, _link: &str, _key: &str) -> Result<Lookup, SendError> {
        Ok(Lookup::ResendSafe)
    }
}
