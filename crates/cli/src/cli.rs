//! Command-line arguments.

use clap::{Args, Parser, Subcommand, ValueEnum};
use std::path::PathBuf;

#[derive(Debug, Parser)]
#[command(
    name = "pregona",
    version,
    about = "Post new feed items to Bluesky, Mastodon, Threads, Telegram, Discord and X",
    long_about = None,
    after_help = "Exit codes: 0 OK, 1 config or usage error, 2 a delivery failed permanently, 3 a feed could not be fetched or parsed."
)]
pub struct Cli {
    #[command(flatten)]
    pub global: Global,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Args, Clone)]
pub struct Global {
    /// Directory with one pipe per YAML file
    #[arg(long, global = true, default_value = "./pipes", value_name = "DIR")]
    pub pipes: PathBuf,

    /// SQLite state file
    #[arg(
        long,
        global = true,
        env = "PREGONA_DB",
        default_value = "./.pregona/state.db",
        value_name = "PATH"
    )]
    pub db: PathBuf,

    /// Print JSON instead of tables
    #[arg(long, global = true)]
    pub json: bool,

    /// More logging: -v for requests, -vv for HTTP traces (secrets redacted)
    #[arg(short, long, global = true, action = clap::ArgAction::Count)]
    pub verbose: u8,

    /// Disable colours
    #[arg(long, global = true)]
    pub no_color: bool,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Create ./pipes with a commented example and an empty state database
    Init,

    /// Validate pipe files, report missing env vars, and test each destination's credentials
    Check {
        /// Skip calling the platforms' auth check endpoints
        #[arg(long)]
        no_auth: bool,
    },

    /// Show the post each destination would get, without posting
    Preview {
        /// Pipe name
        pipe: String,
        /// `latest`, or N for the Nth newest item (1 is the newest)
        #[arg(long, default_value = "latest")]
        item: String,
    },

    /// Poll due feeds, then send due deliveries, then exit
    Run {
        /// Run one pass and exit (the only mode of `run`; use `watch` to keep running)
        #[arg(long)]
        once: bool,
        /// Only this pipe
        #[arg(long)]
        pipe: Option<String>,
        /// Print what would be posted; write nothing and post nothing
        #[arg(long)]
        dry_run: bool,
        /// Check feeds now even if their `every` interval has not passed
        #[arg(long)]
        force: bool,
    },

    /// Keep running: poll each feed on its interval and send deliveries when due
    Watch {
        /// Only this pipe
        #[arg(long)]
        pipe: Option<String>,
    },

    /// Per-pipe checks, counts and destination budgets
    Status,

    /// Deliveries and their attempts
    Log {
        #[arg(long, value_enum)]
        state: Option<LogState>,
        #[arg(long)]
        pipe: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: i64,
    },

    /// Requeue deliveries now
    Retry {
        /// Delivery id (see `pregona log`)
        #[arg(required_unless_present = "failed", conflicts_with = "failed")]
        delivery_id: Option<i64>,
        /// Requeue every failed delivery
        #[arg(long)]
        failed: bool,
        /// With --failed: only this pipe
        #[arg(long, requires = "failed")]
        pipe: Option<String>,
    },

    /// Items waiting for review in pipes with `review: true`
    #[command(subcommand)]
    Review(ReviewCmd),

    /// Post the newest N items that were marked seen when the pipe started
    Backfill {
        pipe: String,
        #[arg(long, value_name = "N")]
        last: i64,
        /// Do not ask for confirmation
        #[arg(long)]
        yes: bool,
    },

    /// Store credentials encrypted with PREGONA_KEY
    #[command(subcommand)]
    Auth(AuthCmd),

    /// Snapshot the database to a new file (SQLite VACUUM INTO)
    Backup { file: PathBuf },
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum LogState {
    Failed,
    Retrying,
    Posted,
    Queued,
    Sending,
    Skipped,
    PendingReview,
}

#[derive(Debug, Subcommand)]
pub enum ReviewCmd {
    /// List items waiting for review
    List {
        #[arg(long)]
        pipe: Option<String>,
    },
    /// Approve an item, optionally editing the text for a destination
    Approve {
        /// Item id (see `pregona review list`)
        item: i64,
        /// Replace the text for one destination: --edit <destination>=<text>
        #[arg(long, value_name = "DEST=TEXT")]
        edit: Vec<String>,
    },
    /// Skip an item
    Skip { item: i64 },
}

#[derive(Debug, Subcommand)]
pub enum AuthCmd {
    /// Prompt for a platform's credentials and store them encrypted
    Add {
        /// bluesky, mastodon, threads, telegram, discord or x
        platform: String,
        /// Name to use in YAML as `auth: <name>` (default: the platform)
        #[arg(long)]
        name: Option<String>,
    },
    /// List stored credentials (names only)
    List,
    /// Check stored credentials against the platform
    Test { name: String },
    /// Delete stored credentials
    Remove { name: String },
}
