//! Platform budgets: X spend, Bluesky write points, Threads quota.

/// X API price per post without a URL, in USD.
pub const X_COST_PLAIN: f64 = 0.015;
/// X API price per post that contains a URL, in USD.
pub const X_COST_WITH_URL: f64 = 0.20;

/// Bluesky write points per post (a `createRecord`).
pub const BSKY_POINTS_PER_POST: f64 = 3.0;
pub const BSKY_POINTS_PER_HOUR: f64 = 5_000.0;
pub const BSKY_POINTS_PER_DAY: f64 = 35_000.0;

/// Threads: posts allowed per rolling 24 hours.
pub const THREADS_POSTS_PER_DAY: i64 = 250;

pub const KIND_X_SPEND: &str = "x_spend";
pub const KIND_BSKY_POINTS: &str = "bsky_points";

/// Estimated X cost of posting `text`.
pub fn x_cost(text: &str) -> f64 {
    if crate::text::contains_url(text) {
        X_COST_WITH_URL
    } else {
        X_COST_PLAIN
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn x_cost_depends_on_url() {
        assert_eq!(x_cost("hello"), X_COST_PLAIN);
        assert_eq!(x_cost("hello https://example.com"), X_COST_WITH_URL);
    }
}
