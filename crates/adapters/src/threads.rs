//! Threads (Meta Graph API): create a container, then publish it.

use crate::common::{Resp, base, error_message, execute, unexpected};
use async_trait::async_trait;
use pregona_core::Platform;
use pregona_core::adapter::{Adapter, Lookup, OutgoingPost, Posted, Quota, SendError};
use pregona_core::config::ResolvedTarget;
use std::time::Duration;

pub const DEFAULT_API: &str = "https://graph.threads.net/v1.0";

/// Graph API error codes that mean "rate limited".
const RATE_LIMIT_CODES: &[i64] = &[4, 17, 32, 613];

pub struct Threads {
    client: reqwest::Client,
    api: String,
    user_id: String,
    token: String,
    card: bool,
}

impl Threads {
    pub fn new(client: reqwest::Client, api: &str, user_id: &str, token: &str, card: bool) -> Self {
        Threads {
            client,
            api: base(Some(api), DEFAULT_API),
            user_id: user_id.to_string(),
            token: token.to_string(),
            card,
        }
    }

    pub fn from_target(client: reqwest::Client, t: &ResolvedTarget) -> pregona_core::Result<Self> {
        Ok(Self::new(
            client,
            t.api_base.as_deref().unwrap_or(DEFAULT_API),
            t.require("user_id")?,
            t.require("access_token")?,
            t.card,
        ))
    }

    fn secrets(&self) -> [&str; 1] {
        [self.token.as_str()]
    }

    /// Graph API errors come back as `{"error": {"code": …}}`, sometimes with HTTP 400.
    fn check(&self, r: Resp) -> Result<Resp, SendError> {
        let code = r.json().pointer("/error/code").and_then(|c| c.as_i64());
        if r.ok() && code.is_none() {
            return Ok(r);
        }
        if r.status == 429 || code.is_some_and(|c| RATE_LIMIT_CODES.contains(&c)) {
            return Err(SendError::RateLimited {
                status: r.status,
                retry_after: crate::common::retry_after(&r.headers, &r.json())
                    .or(Some(Duration::from_secs(3600))),
                message: error_message(&r, &self.secrets()),
            });
        }
        Err(crate::common::classify(&r, &self.secrets()))
    }

    pub fn container_form(&self, post: &OutgoingPost) -> Vec<(&'static str, String)> {
        let mut form = vec![
            ("media_type", "TEXT".to_string()),
            ("text", post.text.clone()),
        ];
        if self.card
            && let Some(link) = &post.link
        {
            form.push(("link_attachment", link.clone()));
        }
        form
    }
}

#[async_trait]
impl Adapter for Threads {
    fn platform(&self) -> Platform {
        Platform::Threads
    }

    async fn check_auth(&self) -> Result<String, SendError> {
        let rb = self.client.get(format!("{}/me", self.api)).query(&[
            ("fields", "id,username"),
            ("access_token", self.token.as_str()),
        ]);
        let r = self.check(execute(rb, &self.secrets()).await?)?;
        let v = r.json();
        let user = v.get("username").and_then(|u| u.as_str()).unwrap_or("?");
        let id = v.get("id").and_then(|u| u.as_str()).unwrap_or("?");
        if id != self.user_id {
            return Ok(format!(
                "@{user} (id {id}; the YAML says user_id {})",
                self.user_id
            ));
        }
        Ok(format!("@{user}"))
    }

    async fn post(&self, post: &OutgoingPost) -> Result<Posted, SendError> {
        // Step 1: create the container. Nothing is visible yet, so a failure
        // here is always safe to retry.
        let mut form = self.container_form(post);
        form.push(("access_token", self.token.clone()));
        let rb = self
            .client
            .post(format!("{}/{}/threads", self.api, self.user_id))
            .form(&form);
        let created = match execute(rb, &self.secrets()).await {
            Err(SendError::Uncertain { message }) => {
                return Err(SendError::Transient {
                    status: None,
                    retry_after: None,
                    message,
                });
            }
            other => self.check(other?)?,
        };
        let creation_id = created
            .json()
            .get("id")
            .and_then(|i| i.as_str())
            .map(str::to_string)
            .ok_or_else(|| SendError::Transient {
                status: Some(created.status),
                retry_after: None,
                message: "Threads returned no container id".into(),
            })?;

        // Step 2: publish.
        let rb = self
            .client
            .post(format!("{}/{}/threads_publish", self.api, self.user_id))
            .form(&[
                ("creation_id", creation_id.as_str()),
                ("access_token", self.token.as_str()),
            ]);
        let r = self.check(execute(rb, &self.secrets()).await?)?;
        let id = r
            .json()
            .get("id")
            .and_then(|i| i.as_str())
            .map(str::to_string)
            .ok_or_else(|| unexpected("Threads publish returned no id"))?;
        Ok(Posted {
            remote_id: id,
            url: None,
            http_status: r.status,
        })
    }

    async fn find_existing(&self, link: &str, _key: &str) -> Result<Lookup, SendError> {
        if link.is_empty() {
            return Ok(Lookup::Unsupported);
        }
        let rb = self
            .client
            .get(format!("{}/{}/threads", self.api, self.user_id))
            .query(&[
                ("fields", "id,text,permalink,link_attachment_url"),
                ("limit", "25"),
                ("access_token", self.token.as_str()),
            ]);
        let r = self.check(execute(rb, &self.secrets()).await?)?;
        for t in r.json()["data"].as_array().into_iter().flatten() {
            let hit = t["text"].as_str().is_some_and(|x| x.contains(link))
                || t["link_attachment_url"].as_str() == Some(link);
            if hit && let Some(id) = t["id"].as_str() {
                return Ok(Lookup::Found {
                    remote_id: id.to_string(),
                    url: t["permalink"].as_str().map(str::to_string),
                });
            }
        }
        Ok(Lookup::NotFound)
    }

    async fn quota(&self) -> Result<Option<Quota>, SendError> {
        let rb = self
            .client
            .get(format!(
                "{}/{}/threads_publishing_limit",
                self.api, self.user_id
            ))
            .query(&[
                ("fields", "quota_usage,config"),
                ("access_token", self.token.as_str()),
            ]);
        let r = self.check(execute(rb, &self.secrets()).await?)?;
        let v = r.json();
        let d = &v["data"][0];
        let Some(used) = d["quota_usage"].as_i64() else {
            return Ok(None);
        };
        let total = d
            .pointer("/config/quota_total")
            .and_then(|t| t.as_i64())
            .unwrap_or(250);
        let window = d
            .pointer("/config/quota_duration")
            .and_then(|t| t.as_u64())
            .unwrap_or(86_400);
        Ok(Some(Quota {
            used,
            total,
            window: Duration::from_secs(window),
        }))
    }
}
