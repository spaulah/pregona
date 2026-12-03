//! Printing helpers.

use comfy_table::{ContentArrangement, Table, presets};
use pregona_core::time::{format_duration, now, rfc3339};
use std::io::IsTerminal;

#[derive(Debug, Clone, Copy)]
pub struct Out {
    pub json: bool,
    pub color: bool,
}

impl Out {
    pub fn new(json: bool, no_color: bool) -> Self {
        let color =
            !no_color && std::env::var_os("NO_COLOR").is_none() && std::io::stdout().is_terminal();
        Out { json, color }
    }

    pub fn table(&self, header: &[&str]) -> Table {
        let mut t = Table::new();
        t.load_preset(presets::UTF8_BORDERS_ONLY)
            .set_content_arrangement(ContentArrangement::Dynamic)
            .set_header(header.to_vec());
        // Built without comfy-table's tty feature: tables never emit colour codes.
        t
    }

    pub fn paint(&self, text: &str, code: &str) -> String {
        if self.color {
            format!("\x1b[{code}m{text}\x1b[0m")
        } else {
            text.to_string()
        }
    }

    pub fn state(&self, s: &str) -> String {
        let code = match s {
            "posted" => "32",
            "failed" => "31",
            "retrying" | "sending" => "33",
            "pending_review" | "queued" => "36",
            _ => "2",
        };
        self.paint(s, code)
    }

    pub fn warn(&self, msg: &str) {
        eprintln!("{} {msg}", self.paint("warning:", "33"));
    }

    pub fn print_json<T: serde::Serialize>(&self, v: &T) -> anyhow::Result<()> {
        println!("{}", serde_json::to_string_pretty(v)?);
        Ok(())
    }
}

/// `2026-12-02 10:00Z (5m ago)` / `(in 5m)`
pub fn when(ts: Option<i64>) -> String {
    let Some(ts) = ts else { return "-".into() };
    if ts <= 0 {
        return "now".into();
    }
    let abs = rfc3339(ts).replace('T', " ");
    let abs = abs
        .trim_end_matches('Z')
        .rsplit_once(':')
        .map(|(a, _)| a)
        .unwrap_or(&abs)
        .to_string()
        + "Z";
    let d = ts - now();
    if d.abs() < 5 {
        format!("{abs} (now)")
    } else if d > 0 {
        format!("{abs} (in {})", format_duration(d))
    } else {
        format!("{abs} ({} ago)", format_duration(-d))
    }
}

pub fn short(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        format!(
            "{}…",
            s.chars().take(n.saturating_sub(1)).collect::<String>()
        )
    }
}
