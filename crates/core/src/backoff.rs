//! Retry schedule.

use std::time::Duration;

/// Delay before retry 1, 2, 3, 4 and 5. After the fifth retry fails, the
/// delivery is marked `failed`.
pub const SCHEDULE: [u64; 5] = [30, 120, 600, 3600, 21_600];

/// Number of attempts allowed in total (the first send plus five retries).
pub const MAX_ATTEMPTS: i64 = SCHEDULE.len() as i64 + 1;

/// What to do after attempt number `attempts` (1-based) failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    RetryIn(Duration),
    GiveUp,
}

/// `retry_after` (from a `Retry-After` header or `retry_after` field) always
/// overrides the schedule.
pub fn next(attempts: i64, retry_after: Option<Duration>) -> Next {
    if attempts >= MAX_ATTEMPTS {
        return Next::GiveUp;
    }
    if let Some(d) = retry_after {
        return Next::RetryIn(d);
    }
    let idx = usize::try_from(attempts.max(1) - 1).unwrap_or(0);
    Next::RetryIn(Duration::from_secs(SCHEDULE[idx.min(SCHEDULE.len() - 1)]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follows_schedule_then_gives_up() {
        let delays: Vec<Next> = (1..=6).map(|a| next(a, None)).collect();
        assert_eq!(
            delays,
            vec![
                Next::RetryIn(Duration::from_secs(30)),
                Next::RetryIn(Duration::from_secs(120)),
                Next::RetryIn(Duration::from_secs(600)),
                Next::RetryIn(Duration::from_secs(3600)),
                Next::RetryIn(Duration::from_secs(21_600)),
                Next::GiveUp,
            ]
        );
    }

    #[test]
    fn retry_after_overrides() {
        assert_eq!(
            next(1, Some(Duration::from_secs(7))),
            Next::RetryIn(Duration::from_secs(7))
        );
        assert_eq!(next(6, Some(Duration::from_secs(7))), Next::GiveUp);
    }
}
