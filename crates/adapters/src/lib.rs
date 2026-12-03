//! Destination adapters: one module per platform.
//!
//! Each adapter implements [`pregona_core::adapter::Adapter`]. The engine
//! builds them through [`DefaultFactory`].

pub mod bluesky;
mod common;
pub mod discord;
pub mod mastodon;
pub mod opengraph;
pub mod telegram;
pub mod threads;
pub mod x;

use pregona_core::Platform;
use pregona_core::adapter::{Adapter, AdapterFactory};
use pregona_core::config::ResolvedTarget;
use std::sync::Arc;

/// Builds real adapters. Holds one HTTP client that every adapter shares.
#[derive(Clone)]
pub struct DefaultFactory {
    client: reqwest::Client,
}

impl Default for DefaultFactory {
    fn default() -> Self {
        DefaultFactory {
            client: pregona_core::http::client(),
        }
    }
}

impl DefaultFactory {
    pub fn new() -> Self {
        Self::default()
    }
}

impl AdapterFactory for DefaultFactory {
    fn build(&self, t: &ResolvedTarget) -> pregona_core::Result<Arc<dyn Adapter>> {
        let c = self.client.clone();
        Ok(match t.platform {
            Platform::Discord => Arc::new(discord::Discord::from_target(c, t)?),
            Platform::Telegram => Arc::new(telegram::Telegram::from_target(c, t)?),
            Platform::Mastodon => Arc::new(mastodon::Mastodon::from_target(c, t)?),
            Platform::Bluesky => Arc::new(bluesky::Bluesky::from_target(c, t)?),
            Platform::Threads => Arc::new(threads::Threads::from_target(c, t)?),
            Platform::X => Arc::new(x::X::from_target(c, t)?),
        })
    }
}
