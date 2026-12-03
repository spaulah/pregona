//! Character counting and fitting posts into each platform's limit.
//!
//! `preview` and `run` both call [`fit`], so what you preview is what posts.

use crate::platform::Platform;
use crate::template::{self, ItemContext};
use serde::Serialize;
use unicode_segmentation::UnicodeSegmentation;

/// Length X and Mastodon count for every URL.
pub const URL_WEIGHT: usize = 23;

/// Count `text` the way `platform` does.
pub fn count(platform: Platform, text: &str) -> usize {
    match platform {
        Platform::X => count_with_urls(text, x_weight),
        Platform::Mastodon => count_with_urls(text, |s| s.chars().count()),
        Platform::Bluesky => text.graphemes(true).count(),
        Platform::Threads | Platform::Discord => text.chars().count(),
        // Telegram measures in UTF-16 code units.
        Platform::Telegram => text.encode_utf16().count(),
    }
}

/// Whether the text contains a URL (X charges more for those).
pub fn contains_url(text: &str) -> bool {
    text.split_whitespace().any(is_url)
}

/// URLs in `text` as byte ranges, in order.
pub fn url_spans(text: &str) -> Vec<(usize, usize)> {
    let mut spans = Vec::new();
    let mut offset = 0;
    for piece in text.split_inclusive(char::is_whitespace) {
        let word = piece.trim_end();
        if is_url(word) {
            let word = trim_url_punctuation(word);
            spans.push((offset, offset + word.len()));
        }
        offset += piece.len();
    }
    spans
}

fn is_url(word: &str) -> bool {
    (word.starts_with("https://") || word.starts_with("http://")) && word.len() > 8
}

/// Drop sentence punctuation that follows a URL, as platforms do.
pub fn trim_url_punctuation(word: &str) -> &str {
    word.trim_end_matches(['.', ',', ';', ':', '!', '?', ')', '"', '\''])
}

fn count_with_urls(text: &str, rest: impl Fn(&str) -> usize) -> usize {
    let mut total = 0;
    let mut last = 0;
    for (start, end) in url_spans(text) {
        total += rest(&text[last..start]) + URL_WEIGHT;
        last = end;
    }
    total + rest(&text[last..])
}

/// X weighting (twitter-text v3): most Latin, punctuation and general
/// symbols count 1; other characters, including CJK and emoji, count 2.
/// An emoji sequence (one grapheme) counts 2 in total.
fn x_weight(s: &str) -> usize {
    s.graphemes(true)
        .map(|g| {
            if is_emoji(g) {
                2
            } else {
                g.chars()
                    .map(|c| {
                        let cp = c as u32;
                        if cp <= 4351
                            || (8192..=8205).contains(&cp)
                            || (8208..=8223).contains(&cp)
                            || (8242..=8247).contains(&cp)
                        {
                            1
                        } else {
                            2
                        }
                    })
                    .sum()
            }
        })
        .sum()
}

fn is_emoji(g: &str) -> bool {
    g.chars().any(|c| {
        let cp = c as u32;
        (0x1F000..=0x1FAFF).contains(&cp) || (0x2600..=0x27BF).contains(&cp) || cp == 0xFE0F
    })
}

/// A post fitted to a platform.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Fitted {
    pub text: String,
    pub count: usize,
    pub limit: usize,
    /// The title (and maybe the summary) was shortened to fit.
    pub truncated: bool,
}

/// Render `template` for `platform`, shortening the title (then the summary)
/// until the post fits. The link is never shortened.
pub fn fit(platform: Platform, template_src: &str, ctx: &ItemContext) -> crate::Result<Fitted> {
    let limit = platform.char_limit();
    let render = |c: &ItemContext| -> crate::Result<(String, usize)> {
        let t = template::render(template_src, c)?;
        let n = count(platform, &t);
        Ok((t, n))
    };

    let (text, n) = render(ctx)?;
    if n <= limit {
        return Ok(Fitted {
            text,
            count: n,
            limit,
            truncated: false,
        });
    }

    // Shorten the title.
    let mut c = ctx.clone();
    if let Some((text, n)) = shrink(&ctx.title, limit, |t| {
        c.title = t;
        render(&c)
    })? {
        return Ok(Fitted {
            text,
            count: n,
            limit,
            truncated: true,
        });
    }

    // Still too long with an empty title: shorten the summary too.
    let mut c = ctx.clone();
    c.title = String::new();
    let title_less = c.clone();
    if let Some((text, n)) = shrink(&ctx.summary, limit, |s| {
        c.summary = s;
        render(&c)
    })? {
        return Ok(Fitted {
            text,
            count: n,
            limit,
            truncated: true,
        });
    }

    let (_, n) = render(&ItemContext {
        summary: String::new(),
        ..title_less
    })?;
    Err(crate::CoreError::Invalid(format!(
        "post is {n} characters even with the title and summary removed; the {} limit is {limit}. Shorten the template.",
        platform.display_name()
    )))
}

/// Binary-search the longest prefix of `value` (in graphemes) for which
/// `render` fits within `limit`. Returns `None` if even an empty value does not fit.
fn shrink(
    value: &str,
    limit: usize,
    mut render: impl FnMut(String) -> crate::Result<(String, usize)>,
) -> crate::Result<Option<(String, usize)>> {
    let total = value.graphemes(true).count();
    let mut best = None;
    let (mut lo, mut hi) = (0usize, total);
    while lo <= hi {
        let mid = lo + (hi - lo) / 2;
        let candidate = template::truncate_graphemes(value, mid);
        let (text, n) = render(candidate)?;
        if n <= limit {
            best = Some((text, n));
            lo = mid + 1;
        } else {
            if mid == 0 {
                break;
            }
            hi = mid - 1;
        }
    }
    Ok(best)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn x_and_mastodon_count_urls_as_23() {
        let t = "Read https://example.com/a/very/long/path/that/goes/on/and/on/forever?x=1 now";
        assert_eq!(count(Platform::X, t), 5 + 23 + 4);
        assert_eq!(count(Platform::Mastodon, t), 5 + 23 + 4);
        assert_eq!(count(Platform::Bluesky, t), t.chars().count());
    }

    #[test]
    fn bluesky_counts_graphemes_with_emoji_and_accents() {
        // "é" as e + combining acute is one grapheme, two code points.
        let decomposed = "Cafe\u{301}";
        assert_eq!(decomposed.chars().count(), 5);
        assert_eq!(count(Platform::Bluesky, decomposed), 4);
        assert_eq!(count(Platform::Bluesky, "Café"), 4);
        // Family emoji: 7 code points, one grapheme.
        assert_eq!(count(Platform::Bluesky, "👨‍👩‍👧‍👦"), 1);
        // Flag: two regional indicators, one grapheme.
        assert_eq!(count(Platform::Bluesky, "🇵🇭 ok"), 4);
        // Skin tone modifier.
        assert_eq!(count(Platform::Bluesky, "👍🏽"), 1);
    }

    #[test]
    fn x_counts_emoji_and_cjk_double() {
        assert_eq!(count(Platform::X, "hi 👨‍👩‍👧‍👦"), 3 + 2);
        assert_eq!(count(Platform::X, "日本"), 4);
        assert_eq!(count(Platform::X, "café"), 4);
    }

    #[test]
    fn telegram_counts_utf16() {
        assert_eq!(count(Platform::Telegram, "😀"), 2);
    }

    #[test]
    fn fit_truncates_title_not_link() {
        let mut ctx = ItemContext::sample();
        ctx.title = "word ".repeat(100);
        let f = fit(Platform::Bluesky, "{{ title }} {{ link }}", &ctx).unwrap();
        assert!(f.truncated);
        assert!(f.count <= 300);
        assert!(
            f.text.ends_with(" https://example.com/news/ferry-schedule"),
            "{}",
            f.text
        );
        assert!(f.text.contains('…'));
        // Greedy: one more grapheme would not fit.
        assert!(f.count >= 290);
    }

    #[test]
    fn fit_on_x_uses_weighted_count() {
        let mut ctx = ItemContext::sample();
        ctx.title = "a".repeat(300);
        let f = fit(Platform::X, "{{ title }} {{ link }}", &ctx).unwrap();
        assert_eq!(f.count, 280);
        assert!(f.text.ends_with(&ctx.link));
    }

    #[test]
    fn fit_reports_impossible() {
        let ctx = ItemContext::sample();
        let template = format!("{}{{{{ title }}}}", "x".repeat(400));
        assert!(fit(Platform::Bluesky, &template, &ctx).is_err());
    }

    #[test]
    fn url_spans_skip_trailing_punctuation() {
        let t = "see https://a.example/x. ok";
        let spans = url_spans(t);
        assert_eq!(&t[spans[0].0..spans[0].1], "https://a.example/x");
    }
}
