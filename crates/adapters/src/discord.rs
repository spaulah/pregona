//! Discord, through a channel webhook.

use crate::common::{bad_config, execute, expect_ok, unexpected};
use async_trait::async_trait;
use pregona_core::Platform;
use pregona_core::adapter::{Adapter, Lookup, OutgoingPost, Posted, SendError};
use pregona_core::config::ResolvedTarget;
use serde_json::json;

/// Discord message flag that hides link embeds.
const SUPPRESS_EMBEDS: u32 = 1 << 2;

pub struct Discord {
    client: reqwest::Client,
    webhook: String,
    /// The secret last path segment of the webhook URL.
    token: String,
    username: Option<String>,
    card: bool,
}

impl Discord {
    pub fn new(client: reqwest::Client, webhook: &str, username: Option<&str>, card: bool) -> Self {
        let webhook = webhook.trim_end_matches('/').to_string();
        let token = webhook
            .split('?')
            .next()
            .and_then(|p| p.rsplit('/').next())
            .unwrap_or_default()
            .to_string();
        Discord {
            client,
            webhook,
            token,
            username: username.map(str::to_string),
            card,
        }
    }

    pub fn from_target(client: reqwest::Client, t: &ResolvedTarget) -> pregona_core::Result<Self> {
        let hook = t.require("webhook")?;
        if !hook.starts_with("https://") && !hook.starts_with("http://") {
            return Err(bad_config("discord `webhook` must be the full webhook URL"));
        }
        Ok(Self::new(client, hook, t.get("username"), t.card))
    }

    /// The webhook URL with a query parameter added.
    fn url_with(&self, query: &str) -> String {
        let sep = if self.webhook.contains('?') { '&' } else { '?' };
        format!("{}{sep}{query}", self.webhook)
    }

    pub fn request_body(&self, post: &OutgoingPost) -> serde_json::Value {
        let mut body = json!({
            "content": post.text,
            // Feed text must never ping @everyone or roles.
            "allowed_mentions": { "parse": [] },
        });
        if let Some(u) = &self.username {
            body["username"] = json!(u);
        }
        if !self.card {
            body["flags"] = json!(SUPPRESS_EMBEDS);
        }
        body
    }
}

#[async_trait]
impl Adapter for Discord {
    fn platform(&self) -> Platform {
        Platform::Discord
    }

    async fn check_auth(&self) -> Result<String, SendError> {
        let secrets = [self.webhook.as_str(), self.token.as_str()];
        let r = expect_ok(
            execute(self.client.get(&self.webhook), &secrets).await?,
            &secrets,
        )?;
        let v = r.json();
        let name = v.get("name").and_then(|n| n.as_str()).unwrap_or("webhook");
        let channel = v.get("channel_id").and_then(|n| n.as_str()).unwrap_or("?");
        Ok(format!("webhook \"{name}\" in channel {channel}"))
    }

    async fn post(&self, post: &OutgoingPost) -> Result<Posted, SendError> {
        let secrets = [self.webhook.as_str(), self.token.as_str()];
        let rb = self
            .client
            .post(self.url_with("wait=true"))
            .json(&self.request_body(post));
        let r = expect_ok(execute(rb, &secrets).await?, &secrets)?;
        let v = r.json();
        let id = v
            .get("id")
            .and_then(|i| i.as_str())
            .ok_or_else(|| unexpected("Discord response has no message id"))?;
        let url = match (
            v.get("guild_id").and_then(|g| g.as_str()),
            v.get("channel_id").and_then(|c| c.as_str()),
        ) {
            (Some(g), Some(c)) => Some(format!("https://discord.com/channels/{g}/{c}/{id}")),
            _ => None,
        };
        Ok(Posted {
            remote_id: id.to_string(),
            url,
            http_status: r.status,
        })
    }

    async fn find_existing(&self, _link: &str, _key: &str) -> Result<Lookup, SendError> {
        // A webhook cannot read the channel.
        Ok(Lookup::Unsupported)
    }
}
