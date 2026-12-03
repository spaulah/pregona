//! Telegram, through the Bot API.

use crate::common::{base, execute, expect_ok, unexpected};
use async_trait::async_trait;
use pregona_core::Platform;
use pregona_core::adapter::{Adapter, Lookup, OutgoingPost, Posted, SendError};
use pregona_core::config::ResolvedTarget;
use serde_json::json;

pub const DEFAULT_API: &str = "https://api.telegram.org";

pub struct Telegram {
    client: reqwest::Client,
    api: String,
    bot_token: String,
    chat: String,
    card: bool,
}

impl Telegram {
    pub fn new(
        client: reqwest::Client,
        api: &str,
        bot_token: &str,
        chat: &str,
        card: bool,
    ) -> Self {
        Telegram {
            client,
            api: base(Some(api), DEFAULT_API),
            bot_token: bot_token.to_string(),
            chat: chat.to_string(),
            card,
        }
    }

    pub fn from_target(client: reqwest::Client, t: &ResolvedTarget) -> pregona_core::Result<Self> {
        Ok(Self::new(
            client,
            t.api_base.as_deref().unwrap_or(DEFAULT_API),
            t.require("bot_token")?,
            t.get("chat").unwrap_or_default(),
            t.card,
        ))
    }

    fn method(&self, name: &str) -> String {
        format!("{}/bot{}/{name}", self.api, self.bot_token)
    }

    /// Chat ids are numbers (`-100…`) or `@channelname`.
    fn chat_id(&self) -> serde_json::Value {
        match self.chat.parse::<i64>() {
            Ok(n) => json!(n),
            Err(_) => json!(self.chat),
        }
    }

    pub fn request_body(&self, post: &OutgoingPost) -> serde_json::Value {
        json!({
            "chat_id": self.chat_id(),
            "text": post.text,
            "link_preview_options": { "is_disabled": !self.card },
        })
    }
}

#[async_trait]
impl Adapter for Telegram {
    fn platform(&self) -> Platform {
        Platform::Telegram
    }

    async fn check_auth(&self) -> Result<String, SendError> {
        let secrets = [self.bot_token.as_str()];
        let me = expect_ok(
            execute(self.client.get(self.method("getMe")), &secrets).await?,
            &secrets,
        )?;
        let bot = me
            .json()
            .pointer("/result/username")
            .and_then(|u| u.as_str())
            .unwrap_or("bot")
            .to_string();
        if self.chat.is_empty() {
            return Ok(format!("@{bot}"));
        }
        let rb = self
            .client
            .post(self.method("getChat"))
            .json(&json!({ "chat_id": self.chat_id() }));
        let chat = expect_ok(execute(rb, &secrets).await?, &secrets)?;
        let title = chat
            .json()
            .pointer("/result/title")
            .and_then(|t| t.as_str())
            .unwrap_or(&self.chat)
            .to_string();
        Ok(format!("@{bot} can see chat \"{title}\""))
    }

    async fn post(&self, post: &OutgoingPost) -> Result<Posted, SendError> {
        let secrets = [self.bot_token.as_str()];
        let rb = self
            .client
            .post(self.method("sendMessage"))
            .json(&self.request_body(post));
        let r = expect_ok(execute(rb, &secrets).await?, &secrets)?;
        let v = r.json();
        let id = v
            .pointer("/result/message_id")
            .and_then(|i| i.as_i64())
            .ok_or_else(|| unexpected("Telegram response has no message_id"))?;
        let url = v
            .pointer("/result/chat/username")
            .and_then(|u| u.as_str())
            .map(|u| format!("https://t.me/{u}/{id}"));
        Ok(Posted {
            remote_id: id.to_string(),
            url,
            http_status: r.status,
        })
    }

    async fn find_existing(&self, _link: &str, _key: &str) -> Result<Lookup, SendError> {
        // Bots cannot read a chat's history.
        Ok(Lookup::Unsupported)
    }
}
