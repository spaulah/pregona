use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// A destination platform.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Platform {
    Bluesky,
    Mastodon,
    Threads,
    Telegram,
    Discord,
    X,
}

impl Platform {
    pub const ALL: [Platform; 6] = [
        Platform::Bluesky,
        Platform::Mastodon,
        Platform::Threads,
        Platform::Telegram,
        Platform::Discord,
        Platform::X,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Platform::Bluesky => "bluesky",
            Platform::Mastodon => "mastodon",
            Platform::Threads => "threads",
            Platform::Telegram => "telegram",
            Platform::Discord => "discord",
            Platform::X => "x",
        }
    }

    pub fn display_name(self) -> &'static str {
        match self {
            Platform::Bluesky => "Bluesky",
            Platform::Mastodon => "Mastodon",
            Platform::Threads => "Threads",
            Platform::Telegram => "Telegram",
            Platform::Discord => "Discord",
            Platform::X => "X",
        }
    }

    /// Fields that must be present in a target of this platform, either in
    /// the YAML or in the stored credential named by `auth:`.
    pub fn required_fields(self) -> &'static [&'static str] {
        match self {
            Platform::Bluesky => &["handle", "password"],
            Platform::Mastodon => &["instance", "token"],
            Platform::Threads => &["user_id", "access_token"],
            Platform::Telegram => &["bot_token", "chat"],
            Platform::Discord => &["webhook"],
            Platform::X => &[
                "consumer_key",
                "consumer_secret",
                "access_token",
                "access_secret",
            ],
        }
    }

    /// Optional platform-specific string fields.
    pub fn optional_fields(self) -> &'static [&'static str] {
        match self {
            Platform::Bluesky => &["service"],
            Platform::Mastodon => &["visibility"],
            Platform::Threads => &[],
            Platform::Telegram => &[],
            Platform::Discord => &["username"],
            Platform::X => &[],
        }
    }

    /// Fields that can be stored with `pregona auth add` and supplied through
    /// `auth: <name>`.
    pub fn credential_fields(self) -> &'static [&'static str] {
        match self {
            Platform::Bluesky => &["handle", "password", "service"],
            Platform::Mastodon => &["instance", "token"],
            Platform::Threads => &["user_id", "access_token"],
            Platform::Telegram => &["bot_token"],
            Platform::Discord => &["webhook"],
            Platform::X => &[
                "consumer_key",
                "consumer_secret",
                "access_token",
                "access_secret",
            ],
        }
    }

    /// Fields whose values are secret and must never be printed.
    pub fn secret_fields(self) -> &'static [&'static str] {
        match self {
            Platform::Bluesky => &["password"],
            Platform::Mastodon => &["token"],
            Platform::Threads => &["access_token"],
            Platform::Telegram => &["bot_token"],
            Platform::Discord => &["webhook"],
            Platform::X => &[
                "consumer_key",
                "consumer_secret",
                "access_token",
                "access_secret",
            ],
        }
    }

    pub fn is_secret_field(self, field: &str) -> bool {
        self.secret_fields().contains(&field)
    }

    /// Character limit of a post on this platform.
    pub fn char_limit(self) -> usize {
        match self {
            Platform::Bluesky => 300,
            Platform::Mastodon => 500,
            Platform::Threads => 500,
            Platform::Telegram => 4096,
            Platform::Discord => 2000,
            Platform::X => 280,
        }
    }

    /// Template used when a target does not set one.
    pub fn default_template(self) -> &'static str {
        match self {
            Platform::Bluesky | Platform::X => "{{ title }} {{ link }}",
            Platform::Mastodon | Platform::Threads => "{{ title }}\n\n{{ link }} {{ hashtags }}",
            Platform::Telegram | Platform::Discord => "{{ title }}\n{{ link }}",
        }
    }
}

impl fmt::Display for Platform {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for Platform {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "bluesky" | "bsky" => Ok(Platform::Bluesky),
            "mastodon" => Ok(Platform::Mastodon),
            "threads" => Ok(Platform::Threads),
            "telegram" => Ok(Platform::Telegram),
            "discord" => Ok(Platform::Discord),
            "x" | "twitter" => Ok(Platform::X),
            other => Err(format!(
                "unknown platform `{other}` (expected one of: bluesky, mastodon, threads, telegram, discord, x)"
            )),
        }
    }
}
