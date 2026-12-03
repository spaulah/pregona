//! Time helpers. All stored timestamps are Unix seconds in UTC.

use chrono::{DateTime, Utc};
use std::time::Duration;

/// Current Unix time in seconds.
pub fn now() -> i64 {
    Utc::now().timestamp()
}

pub fn to_datetime(ts: i64) -> Option<DateTime<Utc>> {
    DateTime::<Utc>::from_timestamp(ts, 0)
}

/// Format a Unix timestamp as RFC 3339, or an empty string if it is out of range.
pub fn rfc3339(ts: i64) -> String {
    to_datetime(ts)
        .map(|d| d.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_default()
}

/// Start of the current calendar month (UTC), as Unix seconds.
pub fn month_start(ts: i64) -> i64 {
    use chrono::Datelike;
    let Some(dt) = to_datetime(ts) else {
        return 0;
    };
    chrono::NaiveDate::from_ymd_opt(dt.year(), dt.month(), 1)
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .map(|d| d.and_utc().timestamp())
        .unwrap_or(0)
}

/// Parse a duration like `30s`, `5m`, `1h`, `1h30m` or `1d`.
pub fn parse_duration(input: &str) -> Result<Duration, String> {
    let s = input.trim();
    if s.is_empty() {
        return Err("empty duration".into());
    }
    let mut total: u64 = 0;
    let mut num = String::new();
    let mut saw_unit = false;
    for ch in s.chars() {
        if ch.is_ascii_digit() {
            num.push(ch);
            continue;
        }
        if ch.is_whitespace() {
            continue;
        }
        let mult = match ch {
            's' => 1,
            'm' => 60,
            'h' => 3600,
            'd' => 86_400,
            _ => {
                return Err(format!(
                    "invalid duration `{input}`: unknown unit `{ch}` (use s, m, h or d, for example 5m)"
                ));
            }
        };
        let n: u64 = num
            .parse()
            .map_err(|_| format!("invalid duration `{input}`: expected a number before `{ch}`"))?;
        num.clear();
        total = total
            .checked_add(n.saturating_mul(mult))
            .ok_or_else(|| format!("invalid duration `{input}`: too large"))?;
        saw_unit = true;
    }
    if !num.is_empty() {
        return Err(format!(
            "invalid duration `{input}`: missing unit (use s, m, h or d, for example 5m)"
        ));
    }
    if !saw_unit {
        return Err(format!("invalid duration `{input}`"));
    }
    Ok(Duration::from_secs(total))
}

/// Format seconds as a short human duration such as `5m` or `1h30m`.
pub fn format_duration(secs: i64) -> String {
    if secs <= 0 {
        return "0s".into();
    }
    let (d, rem) = (secs / 86_400, secs % 86_400);
    let (h, rem) = (rem / 3600, rem % 3600);
    let (m, s) = (rem / 60, rem % 60);
    let mut out = String::new();
    for (v, u) in [(d, "d"), (h, "h"), (m, "m"), (s, "s")] {
        if v > 0 {
            out.push_str(&format!("{v}{u}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_durations() {
        assert_eq!(parse_duration("30s").unwrap().as_secs(), 30);
        assert_eq!(parse_duration("5m").unwrap().as_secs(), 300);
        assert_eq!(parse_duration("1h30m").unwrap().as_secs(), 5400);
        assert_eq!(parse_duration("1d").unwrap().as_secs(), 86_400);
        assert!(parse_duration("5").is_err());
        assert!(parse_duration("5x").is_err());
        assert!(parse_duration("").is_err());
    }

    #[test]
    fn formats_durations() {
        assert_eq!(format_duration(5400), "1h30m");
        assert_eq!(format_duration(45), "45s");
        assert_eq!(format_duration(0), "0s");
    }

    #[test]
    fn month_start_is_first_of_month() {
        // 2026-12-02T10:00:00Z
        let ts = 1_796_205_600;
        assert_eq!(rfc3339(month_start(ts)), "2026-12-01T00:00:00Z");
    }
}
