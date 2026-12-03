//! The interface between the engine and platform adapters.
//!
//! `crates/adapters` implements these traits; the engine only sees them, so
//! adapters can be swapped for fakes in tests.

use crate::config::ResolvedTarget;
use crate::platform::Platform;
use async_trait::async_trait;
use std::sync::Arc;
use std::time::Duration;

/// What to post.
#[derive(Debug, Clone)]
pub struct OutgoingPost {
    /// The final text, already fitted to the platform's limit.
    pub text: String,
    pub link: Option<String>,
    pub title: String,
    pub summary: String,
    pub image_url: Option<String>,
    /// Stable per delivery; Mastodon sends it as `Idempotency-Key`.
    pub idempotency_key: String,
}

/// A successful post.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Posted {
    pub remote_id: String,
    pub url: Option<String>,
    pub http_status: u16,
}

/// Why a send did not succeed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendError {
    /// HTTP 429 or a platform rate-limit error. Retry no earlier than `retry_after`.
    RateLimited {
        status: u16,
        retry_after: Option<Duration>,
        message: String,
    },
    /// Worth retrying on the backoff schedule (5xx, connection refused, ...).
    /// `retry_after` still overrides the schedule when the platform sent one.
    Transient {
        status: Option<u16>,
        retry_after: Option<Duration>,
        message: String,
    },
    /// Retrying will not help (401, 403, 400, ...).
    Permanent {
        status: Option<u16>,
        message: String,
    },
    /// The request may or may not have reached the platform (for example a
    /// read timeout). The engine checks before resending.
    Uncertain { message: String },
}

impl SendError {
    pub fn status(&self) -> Option<u16> {
        match self {
            SendError::RateLimited { status, .. } => Some(*status),
            SendError::Transient { status, .. } | SendError::Permanent { status, .. } => *status,
            SendError::Uncertain { .. } => None,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            SendError::RateLimited { message, .. }
            | SendError::Transient { message, .. }
            | SendError::Permanent { message, .. }
            | SendError::Uncertain { message } => message,
        }
    }
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.status() {
            Some(s) => write!(f, "HTTP {s}: {}", self.message()),
            None => f.write_str(self.message()),
        }
    }
}

/// Result of looking for a post on the platform after an interrupted send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Lookup {
    /// The post exists.
    Found {
        remote_id: String,
        url: Option<String>,
    },
    /// The post does not exist; resending is safe.
    NotFound,
    /// The platform makes resending safe (Mastodon's `Idempotency-Key`).
    ResendSafe,
    /// The platform cannot be checked (Discord webhooks, Telegram bots).
    Unsupported,
}

/// Remaining publishing quota reported by a platform (Threads).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quota {
    pub used: i64,
    pub total: i64,
    /// Length of the quota window.
    pub window: Duration,
}

/// One configured destination.
#[async_trait]
pub trait Adapter: Send + Sync {
    fn platform(&self) -> Platform;

    /// Verify the credentials. Returns a short description of the account.
    async fn check_auth(&self) -> Result<String, SendError>;

    async fn post(&self, post: &OutgoingPost) -> Result<Posted, SendError>;

    /// Look for a post containing `link` among the account's latest posts.
    async fn find_existing(&self, link: &str, idempotency_key: &str) -> Result<Lookup, SendError>;

    /// Publishing quota, for platforms that report one.
    async fn quota(&self) -> Result<Option<Quota>, SendError> {
        Ok(None)
    }
}

/// Builds adapters from resolved targets.
pub trait AdapterFactory: Send + Sync {
    fn build(&self, target: &ResolvedTarget) -> crate::Result<Arc<dyn Adapter>>;
}
