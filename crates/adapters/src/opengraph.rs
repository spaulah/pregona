//! Open Graph tags for link cards.

use scraper::{Html, Selector};

/// Most bytes of HTML read when looking for tags.
const MAX_HTML: usize = 2 * 1024 * 1024;
/// Bluesky's blob limit for card thumbnails.
pub const MAX_IMAGE: usize = 976_560;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpenGraph {
    pub title: Option<String>,
    pub description: Option<String>,
    pub image: Option<String>,
}

/// Fetch a page and read its Open Graph tags. Errors become `None`: a card
/// is nice to have and never blocks a post.
pub async fn fetch(client: &reqwest::Client, url: &str) -> Option<OpenGraph> {
    let resp = client
        .get(url)
        .header(reqwest::header::ACCEPT, "text/html,application/xhtml+xml")
        .send()
        .await
        .ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let final_url = resp.url().clone();
    let bytes = resp.bytes().await.ok()?;
    let html = String::from_utf8_lossy(&bytes[..bytes.len().min(MAX_HTML)]);
    let mut og = parse(&html);
    if let Some(img) = &og.image {
        og.image = final_url.join(img).ok().map(|u| u.to_string());
    }
    Some(og)
}

/// Read `og:title`, `og:description` and `og:image`, falling back to
/// `<title>` and `<meta name="description">`.
pub fn parse(html: &str) -> OpenGraph {
    let doc = Html::parse_document(html);
    let meta = |attr: &str, name: &str| -> Option<String> {
        let sel = Selector::parse(&format!("meta[{attr}=\"{name}\"]")).ok()?;
        doc.select(&sel)
            .filter_map(|e| e.value().attr("content"))
            .map(|c| c.trim().to_string())
            .find(|c| !c.is_empty())
    };
    let title = meta("property", "og:title")
        .or_else(|| meta("name", "twitter:title"))
        .or_else(|| {
            let sel = Selector::parse("title").ok()?;
            doc.select(&sel)
                .next()
                .map(|t| t.text().collect::<String>().trim().to_string())
                .filter(|t| !t.is_empty())
        });
    OpenGraph {
        title,
        description: meta("property", "og:description").or_else(|| meta("name", "description")),
        image: meta("property", "og:image")
            .or_else(|| meta("property", "og:image:url"))
            .or_else(|| meta("name", "twitter:image")),
    }
}

/// Download an image for a card thumbnail, if it is an image and small enough.
pub async fn fetch_image(client: &reqwest::Client, url: &str) -> Option<(Vec<u8>, String)> {
    let resp = client.get(url).send().await.ok()?;
    if !resp.status().is_success() {
        return None;
    }
    let mime = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.split(';').next().unwrap_or("").trim().to_string())
        .unwrap_or_default();
    if !mime.starts_with("image/") {
        return None;
    }
    if resp
        .content_length()
        .is_some_and(|n| n as usize > MAX_IMAGE)
    {
        return None;
    }
    let bytes = resp.bytes().await.ok()?;
    if bytes.len() > MAX_IMAGE {
        return None;
    }
    Some((bytes.to_vec(), mime))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_tags_with_fallbacks() {
        let og = parse(
            r#"<html><head><title> Page </title>
            <meta property="og:title" content="OG Title">
            <meta name="description" content="Plain description">
            <meta property="og:image" content="/img/a.jpg"></head></html>"#,
        );
        assert_eq!(og.title.as_deref(), Some("OG Title"));
        assert_eq!(og.description.as_deref(), Some("Plain description"));
        assert_eq!(og.image.as_deref(), Some("/img/a.jpg"));
        let og = parse("<title>Only title</title>");
        assert_eq!(og.title.as_deref(), Some("Only title"));
        assert_eq!(og.image, None);
    }
}
