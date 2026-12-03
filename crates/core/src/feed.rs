//! Fetching and parsing feeds (RSS, Atom, JSON Feed).

use chrono::{DateTime, Utc};
use reqwest::StatusCode;
use reqwest::header::{ETAG, IF_MODIFIED_SINCE, IF_NONE_MATCH, LAST_MODIFIED};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Largest feed body accepted.
pub const MAX_FEED_BYTES: usize = 10 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum FeedError {
    #[error("{0}")]
    Fetch(String),
    #[error("feed returned HTTP {0}")]
    Status(u16),
    #[error("cannot parse feed: {0}")]
    Parse(String),
}

/// One entry, normalised.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FeedItem {
    pub guid: Option<String>,
    pub link: Option<String>,
    pub title: String,
    /// Plain text: HTML is stripped and whitespace collapsed.
    pub summary: String,
    pub author: Option<String>,
    pub categories: Vec<String>,
    pub published: Option<DateTime<Utc>>,
    pub image_url: Option<String>,
}

#[derive(Debug)]
pub enum FetchResult {
    /// 304: nothing changed since the stored ETag / Last-Modified.
    NotModified,
    Fetched {
        items: Vec<FeedItem>,
        etag: Option<String>,
        last_modified: Option<String>,
        status: u16,
    },
}

/// Fetch a feed with a conditional GET.
pub async fn fetch(
    client: &reqwest::Client,
    url: &str,
    etag: Option<&str>,
    last_modified: Option<&str>,
) -> Result<FetchResult, FeedError> {
    if let Some(path) = url.strip_prefix("file://") {
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|e| FeedError::Fetch(format!("cannot read {path}: {e}")))?;
        let items = parse(&bytes, Some(url))?;
        return Ok(FetchResult::Fetched {
            items,
            etag: None,
            last_modified: None,
            status: 200,
        });
    }

    let mut req = client.get(url).header(
        reqwest::header::ACCEPT,
        "application/rss+xml, application/atom+xml, application/feed+json, application/json;q=0.9, application/xml;q=0.8, text/xml;q=0.8, */*;q=0.5",
    );
    if let Some(e) = etag {
        req = req.header(IF_NONE_MATCH, e);
    }
    if let Some(lm) = last_modified {
        req = req.header(IF_MODIFIED_SINCE, lm);
    }
    tracing::debug!(url = %crate::redact::url(url), "GET feed");
    let resp = req
        .send()
        .await
        .map_err(|e| FeedError::Fetch(crate::http::describe_error(e)))?;
    let status = resp.status();
    tracing::debug!(url = %crate::redact::url(url), status = status.as_u16(), "feed response");
    if status == StatusCode::NOT_MODIFIED {
        return Ok(FetchResult::NotModified);
    }
    if !status.is_success() {
        return Err(FeedError::Status(status.as_u16()));
    }
    let header = |name| {
        resp.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let new_etag = header(ETAG);
    let new_lm = header(LAST_MODIFIED);
    let final_url = resp.url().to_string();
    if resp
        .content_length()
        .is_some_and(|n| n > MAX_FEED_BYTES as u64)
    {
        return Err(FeedError::Fetch("feed is larger than 10 MB".into()));
    }
    let bytes = resp
        .bytes()
        .await
        .map_err(|e| FeedError::Fetch(crate::http::describe_error(e)))?;
    if bytes.len() > MAX_FEED_BYTES {
        return Err(FeedError::Fetch("feed is larger than 10 MB".into()));
    }
    let items = parse(&bytes, Some(&final_url))?;
    Ok(FetchResult::Fetched {
        items,
        etag: new_etag,
        last_modified: new_lm,
        status: status.as_u16(),
    })
}

/// Parse a feed document. Items are returned in document order.
pub fn parse(bytes: &[u8], base_url: Option<&str>) -> Result<Vec<FeedItem>, FeedError> {
    // An empty id tells us the entry had no guid of its own, so dedupe can
    // fall back to the link, as the engine rules require.
    let parser = feed_rs::parser::Builder::new()
        .base_uri(base_url)
        .id_generator(|_, _, _| String::new())
        .build();
    let feed = parser
        .parse(bytes)
        .map_err(|e| FeedError::Parse(e.to_string()))?;

    Ok(feed
        .entries
        .into_iter()
        .map(|e| {
            let link = e
                .links
                .iter()
                .find(|l| l.rel.as_deref().is_none_or(|r| r == "alternate"))
                .or_else(|| e.links.first())
                .map(|l| l.href.trim().to_string())
                .filter(|l| !l.is_empty());
            let title = e
                .title
                .as_ref()
                .map(|t| html_to_text(&t.content))
                .unwrap_or_default();
            let summary = e
                .summary
                .as_ref()
                .map(|s| s.content.clone())
                .or_else(|| e.content.as_ref().and_then(|c| c.body.clone()))
                .map(|s| html_to_text(&s))
                .unwrap_or_default();
            let image_url = e
                .media
                .iter()
                .flat_map(|m| {
                    m.thumbnails.iter().map(|t| t.image.uri.clone()).chain(
                        m.content.iter().filter_map(|c| {
                            let is_image = c
                                .content_type
                                .as_ref()
                                .is_some_and(|t| t.to_string().starts_with("image/"));
                            if is_image {
                                c.url.as_ref().map(|u| u.to_string())
                            } else {
                                None
                            }
                        }),
                    )
                })
                .next();
            let guid = Some(e.id.trim().to_string()).filter(|g| !g.is_empty());
            FeedItem {
                guid,
                link,
                title,
                summary,
                author: e
                    .authors
                    .first()
                    .map(|a| a.name.clone())
                    .filter(|n| !n.is_empty()),
                categories: e
                    .categories
                    .iter()
                    .map(|c| c.label.clone().unwrap_or_else(|| c.term.clone()))
                    .filter(|c| !c.trim().is_empty())
                    .collect(),
                published: e.published.or(e.updated),
                image_url,
            }
        })
        .collect())
}

/// Strip HTML tags, decode entities and collapse whitespace.
pub fn html_to_text(s: &str) -> String {
    let text = if s.contains('<') || s.contains('&') {
        let frag = scraper::Html::parse_fragment(s);
        frag.root_element().text().collect::<Vec<_>>().join(" ")
    } else {
        s.to_string()
    };
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    const RSS: &str = include_str!("../tests/fixtures/feed.rss");
    const ATOM: &str = include_str!("../tests/fixtures/feed.atom");
    const JSON: &str = include_str!("../tests/fixtures/feed.json");

    #[test]
    fn parses_rss() {
        let items = parse(RSS.as_bytes(), None).unwrap();
        insta::assert_yaml_snapshot!("rss", items);
    }

    #[test]
    fn parses_atom() {
        let items = parse(ATOM.as_bytes(), None).unwrap();
        insta::assert_yaml_snapshot!("atom", items);
    }

    #[test]
    fn parses_json_feed() {
        let items = parse(JSON.as_bytes(), None).unwrap();
        insta::assert_yaml_snapshot!("json_feed", items);
    }

    #[test]
    fn rss_without_guid_has_no_guid() {
        let items = parse(RSS.as_bytes(), None).unwrap();
        assert!(items.iter().any(|i| i.guid.is_none()));
    }

    #[test]
    fn strips_html() {
        assert_eq!(
            html_to_text("<p>Hello&nbsp;<b>world</b> &amp; more</p>"),
            "Hello world & more"
        );
    }

    #[test]
    fn garbage_is_a_parse_error() {
        assert!(matches!(
            parse(b"not a feed", None),
            Err(FeedError::Parse(_))
        ));
    }
}
