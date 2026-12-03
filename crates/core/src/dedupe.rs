//! Item identity.

use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};

/// `item_key = sha256(source_id + (guid or link or title+published))`, hex encoded.
///
/// A `:` separates the source id from the rest so that source 1 + guid `23`
/// and source 12 + guid `3` cannot collide.
fn non_empty(s: Option<&str>) -> Option<&str> {
    s.map(str::trim).filter(|s| !s.is_empty())
}

pub fn item_key(
    source_id: i64,
    guid: Option<&str>,
    link: Option<&str>,
    title: &str,
    published: Option<DateTime<Utc>>,
) -> String {
    let basis = match (non_empty(guid), non_empty(link)) {
        (Some(g), _) => g.to_string(),
        (None, Some(l)) => l.to_string(),
        (None, None) => format!(
            "{}{}",
            title.trim(),
            published.map(|p| p.to_rfc3339()).unwrap_or_default()
        ),
    };
    let mut h = Sha256::new();
    h.update(source_id.to_string().as_bytes());
    h.update(b":");
    h.update(basis.as_bytes());
    let digest = h.finalize();
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefers_guid_then_link_then_title() {
        let a = item_key(1, Some("g1"), Some("https://x/1"), "T", None);
        let b = item_key(1, Some("g1"), Some("https://x/other"), "Other", None);
        assert_eq!(a, b);
        let c = item_key(1, None, Some("https://x/1"), "T", None);
        let d = item_key(1, Some(""), Some("https://x/1"), "Changed", None);
        assert_eq!(c, d);
        assert_ne!(a, c);
        assert_ne!(item_key(2, Some("g1"), None, "", None), a);
        assert_eq!(a.len(), 64);
    }

    #[test]
    fn source_prefix_cannot_collide() {
        assert_ne!(
            item_key(1, Some("23"), None, "", None),
            item_key(12, Some("3"), None, "", None)
        );
    }
}
