//! Post templates (minijinja).
//!
//! Variables: `title`, `link`, `summary`, `author`, `categories`, `hashtags`,
//! `published`. Filter: `truncate(n)` cuts to at most `n` graphemes, ending
//! with `…` when it cut anything.

use chrono::{DateTime, Utc};
use minijinja::{Environment, UndefinedBehavior};
use serde::Serialize;
use unicode_segmentation::UnicodeSegmentation;

/// The values a template can use.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct ItemContext {
    pub title: String,
    pub link: String,
    pub summary: String,
    pub author: String,
    pub categories: Vec<String>,
    pub hashtags: String,
    pub published: String,
}

impl ItemContext {
    pub fn new(
        title: &str,
        link: Option<&str>,
        summary: &str,
        author: Option<&str>,
        categories: &[String],
        published: Option<DateTime<Utc>>,
    ) -> Self {
        ItemContext {
            title: title.trim().to_string(),
            link: link.unwrap_or_default().to_string(),
            summary: summary.trim().to_string(),
            author: author.unwrap_or_default().to_string(),
            categories: categories.to_vec(),
            hashtags: hashtags(categories),
            published: published
                .map(|d| d.format("%Y-%m-%d").to_string())
                .unwrap_or_default(),
        }
    }

    /// A sample item used to validate templates.
    pub fn sample() -> Self {
        ItemContext::new(
            "Harbour board approves new ferry schedule",
            Some("https://example.com/news/ferry-schedule"),
            "The board voted 5-2 on Tuesday.",
            Some("Staff"),
            &["Local News".into(), "transport".into()],
            None,
        )
    }
}

/// Turn categories into hashtags: `local news` becomes `#LocalNews`.
pub fn hashtags(categories: &[String]) -> String {
    let mut tags: Vec<String> = Vec::new();
    for c in categories {
        let mut tag = String::from("#");
        for word in c.split(|ch: char| !ch.is_alphanumeric()) {
            let mut chars = word.chars();
            if let Some(first) = chars.next() {
                tag.extend(first.to_uppercase());
                tag.push_str(chars.as_str());
            }
        }
        if tag.len() > 1 && !tags.contains(&tag) {
            tags.push(tag);
        }
    }
    tags.join(" ")
}

/// Cut `s` to at most `n` graphemes, ending with `…` if anything was cut.
pub fn truncate_graphemes(s: &str, n: usize) -> String {
    let count = s.graphemes(true).count();
    if count <= n {
        return s.to_string();
    }
    if n == 0 {
        return String::new();
    }
    let kept: String = s.graphemes(true).take(n - 1).collect();
    format!("{}…", kept.trim_end())
}

fn environment() -> Environment<'static> {
    let mut env = Environment::new();
    env.set_undefined_behavior(UndefinedBehavior::Strict);
    env.set_keep_trailing_newline(false);
    env.add_filter("truncate", |s: String, n: usize| truncate_graphemes(&s, n));
    env
}

/// Render a template against an item.
pub fn render(template: &str, ctx: &ItemContext) -> crate::Result<String> {
    let env = environment();
    let out = env
        .render_str(template, ctx)
        .map_err(|e| crate::CoreError::Template(describe(&e)))?;
    Ok(tidy(&out))
}

/// Check a template compiles and only uses known variables.
pub fn validate(template: &str) -> Result<(), String> {
    environment()
        .render_str(template, ItemContext::sample())
        .map(|_| ())
        .map_err(|e| describe(&e))
}

fn describe(e: &minijinja::Error) -> String {
    let mut msg = e.kind().to_string();
    if let Some(detail) = e.detail() {
        msg.push_str(": ");
        msg.push_str(detail);
    }
    if let Some(line) = e.line() {
        msg.push_str(&format!(" (template line {line})"));
    }
    msg
}

/// Remove trailing spaces on each line and blank lines at the ends, so an
/// empty `{{ hashtags }}` or `{{ summary }}` leaves no stray whitespace.
fn tidy(s: &str) -> String {
    let lines: Vec<&str> = s.lines().map(str::trim_end).collect();
    let mut out = lines.join("\n");
    while out.contains("\n\n\n") {
        out = out.replace("\n\n\n", "\n\n");
    }
    out.trim().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_with_truncate() {
        let mut ctx = ItemContext::sample();
        ctx.summary = "a".repeat(50);
        let out = render(
            "{{ title }}\n\n{{ summary | truncate(10) }}\n{{ link }} {{ hashtags }}",
            &ctx,
        )
        .unwrap();
        assert_eq!(
            out,
            "Harbour board approves new ferry schedule\n\naaaaaaaaa…\nhttps://example.com/news/ferry-schedule #LocalNews #Transport"
        );
    }

    #[test]
    fn empty_hashtags_leave_no_trailing_space() {
        let mut ctx = ItemContext::sample();
        ctx.hashtags.clear();
        assert_eq!(
            render("{{ title }} {{ hashtags }}", &ctx).unwrap(),
            ctx.title
        );
    }

    #[test]
    fn unknown_variable_is_an_error() {
        assert!(validate("{{ titel }}").is_err());
        assert!(validate("{{ title | truncate(5) }}").is_ok());
        assert!(validate("{{ title").is_err());
    }

    #[test]
    fn truncate_counts_graphemes() {
        assert_eq!(truncate_graphemes("héllo wörld", 6), "héllo…");
        assert_eq!(truncate_graphemes("👨‍👩‍👧‍👦👨‍👩‍👧‍👦👨‍👩‍👧‍👦", 2), "👨‍👩‍👧‍👦…");
        assert_eq!(truncate_graphemes("short", 10), "short");
    }
}
