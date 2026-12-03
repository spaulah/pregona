//! X (API v2) with OAuth 1.0a user keys.

use crate::common::{base, execute, expect_ok, unexpected};
use async_trait::async_trait;
use base64::Engine as _;
use hmac::{Hmac, Mac};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use pregona_core::Platform;
use pregona_core::adapter::{Adapter, Lookup, OutgoingPost, Posted, SendError};
use pregona_core::config::ResolvedTarget;
use serde_json::json;
use sha1::Sha1;

pub const DEFAULT_API: &str = "https://api.x.com";

/// RFC 3986 unreserved characters stay; everything else is encoded.
const OAUTH: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

fn enc(s: &str) -> String {
    utf8_percent_encode(s, OAUTH).to_string()
}

/// OAuth 1.0a user credentials.
#[derive(Clone)]
pub struct Keys {
    pub consumer_key: String,
    pub consumer_secret: String,
    pub access_token: String,
    pub access_secret: String,
}

/// Build the `Authorization: OAuth …` header (HMAC-SHA1).
///
/// `params` are the query and form parameters that are part of the
/// signature; JSON bodies are not.
pub fn oauth_header(
    method: &str,
    url: &str,
    params: &[(&str, &str)],
    keys: &Keys,
    nonce: &str,
    timestamp: i64,
) -> String {
    let ts = timestamp.to_string();
    let oauth: Vec<(&str, &str)> = vec![
        ("oauth_consumer_key", keys.consumer_key.as_str()),
        ("oauth_nonce", nonce),
        ("oauth_signature_method", "HMAC-SHA1"),
        ("oauth_timestamp", ts.as_str()),
        ("oauth_token", keys.access_token.as_str()),
        ("oauth_version", "1.0"),
    ];
    let mut all: Vec<(String, String)> = oauth
        .iter()
        .chain(params.iter())
        .map(|(k, v)| (enc(k), enc(v)))
        .collect();
    all.sort();
    let param_string = all
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let base_string = format!(
        "{}&{}&{}",
        method.to_uppercase(),
        enc(url),
        enc(&param_string)
    );
    let key = format!(
        "{}&{}",
        enc(&keys.consumer_secret),
        enc(&keys.access_secret)
    );
    let signature = match Hmac::<Sha1>::new_from_slice(key.as_bytes()) {
        Ok(mut mac) => {
            mac.update(base_string.as_bytes());
            base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
        }
        Err(_) => String::new(),
    };
    let mut header: Vec<(&str, String)> = oauth.iter().map(|(k, v)| (*k, v.to_string())).collect();
    header.push(("oauth_signature", signature));
    header.sort();
    format!(
        "OAuth {}",
        header
            .iter()
            .map(|(k, v)| format!("{}=\"{}\"", enc(k), enc(v)))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

fn nonce() -> String {
    use rand::RngCore;
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub struct X {
    client: reqwest::Client,
    api: String,
    keys: Keys,
}

impl X {
    pub fn new(client: reqwest::Client, api: &str, keys: Keys) -> Self {
        X {
            client,
            api: base(Some(api), DEFAULT_API),
            keys,
        }
    }

    pub fn from_target(client: reqwest::Client, t: &ResolvedTarget) -> pregona_core::Result<Self> {
        Ok(Self::new(
            client,
            t.api_base.as_deref().unwrap_or(DEFAULT_API),
            Keys {
                consumer_key: t.require("consumer_key")?.to_string(),
                consumer_secret: t.require("consumer_secret")?.to_string(),
                access_token: t.require("access_token")?.to_string(),
                access_secret: t.require("access_secret")?.to_string(),
            },
        ))
    }

    fn secrets(&self) -> [&str; 4] {
        [
            self.keys.consumer_key.as_str(),
            self.keys.consumer_secret.as_str(),
            self.keys.access_token.as_str(),
            self.keys.access_secret.as_str(),
        ]
    }

    fn signed(
        &self,
        method: reqwest::Method,
        path: &str,
        query: &[(&str, &str)],
    ) -> reqwest::RequestBuilder {
        let url = format!("{}{path}", self.api);
        let header = oauth_header(
            method.as_str(),
            &url,
            query,
            &self.keys,
            &nonce(),
            pregona_core::time::now(),
        );
        self.client
            .request(method, &url)
            .query(query)
            .header(reqwest::header::AUTHORIZATION, header)
    }

    async fn me(&self) -> Result<(String, String), SendError> {
        let r = execute(
            self.signed(reqwest::Method::GET, "/2/users/me", &[]),
            &self.secrets(),
        )
        .await?;
        let r = expect_ok(r, &self.secrets())?;
        let v = r.json();
        let id = v
            .pointer("/data/id")
            .and_then(|x| x.as_str())
            .unwrap_or_default()
            .to_string();
        let user = v
            .pointer("/data/username")
            .and_then(|x| x.as_str())
            .unwrap_or("?")
            .to_string();
        Ok((id, user))
    }
}

#[async_trait]
impl Adapter for X {
    fn platform(&self) -> Platform {
        Platform::X
    }

    async fn check_auth(&self) -> Result<String, SendError> {
        let (_, user) = self.me().await?;
        Ok(format!("@{user}"))
    }

    async fn post(&self, post: &OutgoingPost) -> Result<Posted, SendError> {
        let rb = self
            .signed(reqwest::Method::POST, "/2/tweets", &[])
            .json(&json!({ "text": post.text }));
        let r = expect_ok(execute(rb, &self.secrets()).await?, &self.secrets())?;
        let id = r
            .json()
            .pointer("/data/id")
            .and_then(|i| i.as_str())
            .map(str::to_string)
            .ok_or_else(|| unexpected("X response has no tweet id"))?;
        let url = Some(format!("https://x.com/i/web/status/{id}"));
        Ok(Posted {
            remote_id: id,
            url,
            http_status: r.status,
        })
    }

    async fn find_existing(&self, link: &str, _key: &str) -> Result<Lookup, SendError> {
        if link.is_empty() {
            return Ok(Lookup::Unsupported);
        }
        let (id, _) = self.me().await?;
        if id.is_empty() {
            return Err(unexpected("X did not return the user id"));
        }
        let q = [("max_results", "20"), ("tweet.fields", "entities")];
        let r = execute(
            self.signed(reqwest::Method::GET, &format!("/2/users/{id}/tweets"), &q),
            &self.secrets(),
        )
        .await?;
        let r = expect_ok(r, &self.secrets())?;
        for t in r.json()["data"].as_array().into_iter().flatten() {
            let in_urls = t
                .pointer("/entities/urls")
                .and_then(|u| u.as_array())
                .is_some_and(|us| us.iter().any(|u| u["expanded_url"].as_str() == Some(link)));
            if (in_urls || t["text"].as_str().is_some_and(|x| x.contains(link)))
                && let Some(tid) = t["id"].as_str()
            {
                return Ok(Lookup::Found {
                    remote_id: tid.to_string(),
                    url: Some(format!("https://x.com/i/web/status/{tid}")),
                });
            }
        }
        Ok(Lookup::NotFound)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The worked example from the X developer docs ("Creating a signature").
    #[test]
    fn signature_matches_documented_example() {
        let keys = Keys {
            consumer_key: "xvz1evFS4wEEPTGEFPHBog".into(),
            consumer_secret: "kAcSOqF21Fu85e7zjz7ZN2U4ZRhfV3WpwPAoE3Z7kBw".into(),
            access_token: "370773112-GmHxMAgYyLbNEtIKZeRNFsMKPR9EyMZeS9weJAEb".into(),
            access_secret: "LswwdoUaIvS8ltyTt5jkRh4J50vUPVVHtR2YPi5kE".into(),
        };
        let h = oauth_header(
            "POST",
            "https://api.twitter.com/1.1/statuses/update.json",
            &[
                ("include_entities", "true"),
                (
                    "status",
                    "Hello Ladies + Gentlemen, a signed OAuth request!",
                ),
            ],
            &keys,
            "kYjzVBB8Y0ZFabxSWbWovY3uYSQ2pTgmZeNu2VS4cg",
            1_318_622_958,
        );
        assert!(
            h.contains("oauth_signature=\"hCtSmYh%2BiHYCEqBWrE7C7hYmtUk%3D\""),
            "{h}"
        );
        assert!(h.starts_with("OAuth oauth_consumer_key=\"xvz1evFS4wEEPTGEFPHBog\""));
    }
}
