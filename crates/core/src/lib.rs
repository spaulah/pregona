//! Pregona engine.
//!
//! Everything that decides *what* gets posted, *when*, and *how many times*
//! lives here so the CLI (phase 1) and the server (phase 2) share it. This
//! crate must never depend on `clap` or any other front-end crate.

pub mod adapter;
pub mod backoff;
pub mod budget;
pub mod config;
pub mod dedupe;
pub mod engine;
pub mod error;
pub mod feed;
pub mod http;
pub mod platform;
pub mod redact;
pub mod secrets;
pub mod store;
pub mod template;
pub mod text;
pub mod time;

pub use error::{CoreError, Result};
pub use platform::Platform;

/// Product version, used in the HTTP user agent.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Repository URL, used in the HTTP user agent.
pub const REPO_URL: &str = "https://github.com/ghzelle/pregona";
