//! State in SQLite.
//!
//! This is the only module that contains SQL. Every query takes the
//! workspace id as its first argument (the CLI always uses
//! [`DEFAULT_WORKSPACE`]); phase 2 adds more workspaces on the same schema.

use crate::feed::FeedItem;
use crate::platform::Platform;
use crate::{CoreError, Result};
use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow};
use sqlx::{Row, SqlitePool};
use std::collections::HashMap;
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

pub type WorkspaceId = i64;
pub const DEFAULT_WORKSPACE: WorkspaceId = 1;

static MIGRATOR: sqlx::migrate::Migrator = sqlx::migrate!("./migrations");

/// Delivery states. Stored as the snake_case names.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    PendingReview,
    Queued,
    Sending,
    Posted,
    Retrying,
    Failed,
    Skipped,
}

impl DeliveryState {
    pub fn as_str(self) -> &'static str {
        match self {
            DeliveryState::PendingReview => "pending_review",
            DeliveryState::Queued => "queued",
            DeliveryState::Sending => "sending",
            DeliveryState::Posted => "posted",
            DeliveryState::Retrying => "retrying",
            DeliveryState::Failed => "failed",
            DeliveryState::Skipped => "skipped",
        }
    }
}

impl FromStr for DeliveryState {
    type Err = String;
    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        Ok(match s {
            "pending_review" => DeliveryState::PendingReview,
            "queued" => DeliveryState::Queued,
            "sending" => DeliveryState::Sending,
            "posted" => DeliveryState::Posted,
            "retrying" => DeliveryState::Retrying,
            "failed" => DeliveryState::Failed,
            "skipped" => DeliveryState::Skipped,
            other => return Err(format!("unknown delivery state `{other}`")),
        })
    }
}

impl std::fmt::Display for DeliveryState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone)]
pub struct Store {
    pool: SqlitePool,
}

#[derive(Debug, Clone)]
pub struct SyncedPipe {
    pub pipe_id: i64,
    pub source_id: i64,
    /// Destination ids by target name.
    pub destinations: HashMap<String, i64>,
}

#[derive(Debug, Clone)]
pub struct SourceRow {
    pub id: i64,
    pub pipe_id: i64,
    pub url: String,
    pub every_secs: i64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub initialized_at: Option<i64>,
    pub last_checked_at: Option<i64>,
    pub last_error: Option<String>,
}

impl SourceRow {
    pub fn is_due(&self, now: i64) -> bool {
        self.last_checked_at
            .is_none_or(|t| t + self.every_secs <= now)
    }
    pub fn next_check_at(&self) -> i64 {
        self.last_checked_at
            .map(|t| t + self.every_secs)
            .unwrap_or(0)
    }
}

/// A delivery to create alongside a new item.
#[derive(Debug, Clone)]
pub struct NewDelivery {
    pub destination_id: i64,
    pub state: DeliveryState,
    pub note: Option<String>,
}

/// A claimed delivery with everything needed to send it.
#[derive(Debug, Clone)]
pub struct Job {
    pub delivery_id: i64,
    pub item_id: i64,
    pub destination_id: i64,
    pub pipe: String,
    pub destination: String,
    pub platform: Platform,
    pub account: String,
    pub attempt_count: i64,
    pub text_override: Option<String>,
    pub text: Option<String>,
    pub idempotency_key: String,
    pub send_started_at: Option<i64>,
    pub blocked_until: Option<i64>,
    pub item: FeedItem,
}

#[derive(Debug, Clone, Serialize)]
pub struct AttemptRow {
    pub started_at: i64,
    pub finished_at: Option<i64>,
    pub http_status: Option<i64>,
    pub outcome: String,
    pub error: Option<String>,
    pub next_retry_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DeliveryRow {
    pub id: i64,
    pub item_id: i64,
    pub pipe: String,
    pub destination: String,
    pub platform: String,
    pub state: String,
    pub title: String,
    pub link: Option<String>,
    pub attempt_count: i64,
    pub next_attempt_at: Option<i64>,
    pub last_error: Option<String>,
    pub remote_url: Option<String>,
    pub text: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
    pub posted_at: Option<i64>,
    pub attempts: Vec<AttemptRow>,
}

#[derive(Debug, Clone, Default)]
pub struct LogFilter {
    pub state: Option<DeliveryState>,
    pub pipe: Option<String>,
    pub limit: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReviewDestination {
    pub delivery_id: i64,
    pub destination: String,
    pub platform: String,
    pub text_override: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ReviewItem {
    pub item_id: i64,
    pub pipe: String,
    pub title: String,
    pub link: Option<String>,
    pub published_at: Option<i64>,
    pub destinations: Vec<ReviewDestination>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ItemSummary {
    pub item_id: i64,
    pub title: String,
    pub link: Option<String>,
    pub published_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct DeliveryCounts {
    pub items_24h: i64,
    pub posted_24h: i64,
    pub queued: i64,
    pub sending: i64,
    pub retrying: i64,
    pub failed: i64,
    pub pending_review: i64,
}

#[derive(Debug, Clone, Serialize)]
pub struct DestinationRow {
    pub id: i64,
    pub pipe: String,
    pub name: String,
    pub platform: Platform,
    pub account: String,
    pub active: bool,
    pub blocked_until: Option<i64>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CredentialInfo {
    pub name: String,
    pub platform: String,
    pub created_at: i64,
    pub updated_at: i64,
}

pub struct CredentialRow {
    pub name: String,
    pub platform: Platform,
    pub nonce: Vec<u8>,
    pub ciphertext: Vec<u8>,
}

/// Outcome of a conditional budget reservation.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Reservation {
    Reserved,
    /// The budget is exhausted until this time (Unix seconds), if known.
    Exhausted {
        until: Option<i64>,
        used: f64,
    },
}

fn parse_platform(s: &str) -> Result<Platform> {
    Platform::from_str(s).map_err(CoreError::Invalid)
}

fn random_key() -> String {
    use rand::RngCore;
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn item_from_row(r: &SqliteRow) -> Result<FeedItem> {
    let cats: String = r.try_get("categories")?;
    let published: Option<i64> = r.try_get("published_at")?;
    Ok(FeedItem {
        guid: r.try_get("guid")?,
        link: r.try_get("link")?,
        title: r.try_get("title")?,
        summary: r.try_get("summary")?,
        author: r.try_get("author")?,
        categories: serde_json::from_str(&cats).unwrap_or_default(),
        published: published.and_then(|p| DateTime::<Utc>::from_timestamp(p, 0)),
        image_url: r.try_get("image_url")?,
    })
}

impl Store {
    /// Open (creating if needed) the database at `path` and run migrations.
    pub async fn open(path: &Path) -> Result<Store> {
        if let Some(dir) = path.parent()
            && !dir.as_os_str().is_empty()
        {
            std::fs::create_dir_all(dir)?;
        }
        let opts = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(30))
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(opts)
            .await?;
        MIGRATOR.run(&pool).await?;
        Ok(Store { pool })
    }

    /// Open an existing database without writing to it. Returns `None` if the
    /// file does not exist.
    pub async fn open_read_only(path: &Path) -> Result<Option<Store>> {
        if !path.exists() {
            return Ok(None);
        }
        let opts = SqliteConnectOptions::new()
            .filename(path)
            .read_only(true)
            .busy_timeout(Duration::from_secs(30));
        let pool = SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(opts)
            .await?;
        Ok(Some(Store { pool }))
    }

    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    pub async fn close(&self) {
        self.pool.close().await;
    }

    /// Snapshot the database with `VACUUM INTO`.
    pub async fn backup(&self, _ws: WorkspaceId, dest: &Path) -> Result<()> {
        if dest.exists() {
            return Err(CoreError::Invalid(format!(
                "{} already exists; choose a new file name",
                dest.display()
            )));
        }
        let dest = dest
            .to_str()
            .ok_or_else(|| CoreError::Invalid("backup path must be valid UTF-8".into()))?;
        sqlx::query("VACUUM INTO ?")
            .bind(dest)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Config sync
    // -----------------------------------------------------------------------

    /// Create or update a pipe, its current source and its destinations.
    #[allow(clippy::too_many_arguments)]
    pub async fn sync_pipe(
        &self,
        ws: WorkspaceId,
        name: &str,
        review: bool,
        feed_url: &str,
        every_secs: i64,
        targets: &[(String, Platform, String)],
        now: i64,
    ) -> Result<SyncedPipe> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let pipe_id: i64 = sqlx::query_scalar(
            "INSERT INTO pipes (workspace_id, name, review, active, created_at, updated_at)
             VALUES (?, ?, ?, 1, ?, ?)
             ON CONFLICT (workspace_id, name) DO UPDATE SET
                review = excluded.review, active = 1, updated_at = excluded.updated_at
             RETURNING id",
        )
        .bind(ws)
        .bind(name)
        .bind(review)
        .bind(now)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;

        let source_id: i64 = sqlx::query_scalar(
            "INSERT INTO sources (workspace_id, pipe_id, kind, url, every_secs, created_at)
             VALUES (?, ?, 'feed', ?, ?, ?)
             ON CONFLICT (pipe_id, url) DO UPDATE SET every_secs = excluded.every_secs
             RETURNING id",
        )
        .bind(ws)
        .bind(pipe_id)
        .bind(feed_url)
        .bind(every_secs)
        .bind(now)
        .fetch_one(&mut *tx)
        .await?;

        let mut destinations = HashMap::new();
        for (tname, platform, account) in targets {
            let id: i64 = sqlx::query_scalar(
                "INSERT INTO destinations (workspace_id, pipe_id, name, platform, account, active, created_at)
                 VALUES (?, ?, ?, ?, ?, 1, ?)
                 ON CONFLICT (pipe_id, name) DO UPDATE SET
                    platform = excluded.platform, account = excluded.account, active = 1
                 RETURNING id",
            )
            .bind(ws)
            .bind(pipe_id)
            .bind(tname)
            .bind(platform.as_str())
            .bind(account)
            .bind(now)
            .fetch_one(&mut *tx)
            .await?;
            destinations.insert(tname.clone(), id);
        }

        let existing: Vec<(i64, String)> = sqlx::query_as(
            "SELECT id, name FROM destinations WHERE workspace_id = ? AND pipe_id = ? AND active = 1",
        )
        .bind(ws)
        .bind(pipe_id)
        .fetch_all(&mut *tx)
        .await?;
        for (id, dname) in existing {
            if !destinations.contains_key(&dname) {
                sqlx::query("UPDATE destinations SET active = 0 WHERE workspace_id = ? AND id = ?")
                    .bind(ws)
                    .bind(id)
                    .execute(&mut *tx)
                    .await?;
            }
        }
        tx.commit().await?;
        Ok(SyncedPipe {
            pipe_id,
            source_id,
            destinations,
        })
    }

    /// Mark pipes that are no longer in the config as inactive.
    pub async fn deactivate_pipes_except(&self, ws: WorkspaceId, keep: &[String]) -> Result<()> {
        let rows: Vec<(i64, String)> =
            sqlx::query_as("SELECT id, name FROM pipes WHERE workspace_id = ? AND active = 1")
                .bind(ws)
                .fetch_all(&self.pool)
                .await?;
        for (id, name) in rows {
            if !keep.contains(&name) {
                sqlx::query("UPDATE pipes SET active = 0 WHERE workspace_id = ? AND id = ?")
                    .bind(ws)
                    .bind(id)
                    .execute(&self.pool)
                    .await?;
            }
        }
        Ok(())
    }

    /// Look up a pipe's current source and destinations without writing.
    pub async fn find_pipe(
        &self,
        ws: WorkspaceId,
        name: &str,
        feed_url: &str,
    ) -> Result<Option<(i64, Option<SourceRow>, HashMap<String, i64>)>> {
        let pipe_id: Option<i64> =
            sqlx::query_scalar("SELECT id FROM pipes WHERE workspace_id = ? AND name = ?")
                .bind(ws)
                .bind(name)
                .fetch_optional(&self.pool)
                .await?;
        let Some(pipe_id) = pipe_id else {
            return Ok(None);
        };
        let source_id: Option<i64> = sqlx::query_scalar(
            "SELECT id FROM sources WHERE workspace_id = ? AND pipe_id = ? AND url = ?",
        )
        .bind(ws)
        .bind(pipe_id)
        .bind(feed_url)
        .fetch_optional(&self.pool)
        .await?;
        let source = match source_id {
            Some(id) => Some(self.source(ws, id).await?),
            None => None,
        };
        let dests: Vec<(String, i64)> = sqlx::query_as(
            "SELECT name, id FROM destinations WHERE workspace_id = ? AND pipe_id = ? AND active = 1",
        )
        .bind(ws)
        .bind(pipe_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(Some((pipe_id, source, dests.into_iter().collect())))
    }

    // -----------------------------------------------------------------------
    // Sources and items
    // -----------------------------------------------------------------------

    pub async fn source(&self, ws: WorkspaceId, source_id: i64) -> Result<SourceRow> {
        let r = sqlx::query(
            "SELECT id, pipe_id, url, every_secs, etag, last_modified, initialized_at,
                    last_checked_at, last_error
             FROM sources WHERE workspace_id = ? AND id = ?",
        )
        .bind(ws)
        .bind(source_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| CoreError::NotFound(format!("source {source_id} not found")))?;
        Ok(SourceRow {
            id: r.try_get("id")?,
            pipe_id: r.try_get("pipe_id")?,
            url: r.try_get("url")?,
            every_secs: r.try_get("every_secs")?,
            etag: r.try_get("etag")?,
            last_modified: r.try_get("last_modified")?,
            initialized_at: r.try_get("initialized_at")?,
            last_checked_at: r.try_get("last_checked_at")?,
            last_error: r.try_get("last_error")?,
        })
    }

    /// Record a successful fetch (200). Replaces the stored validators.
    pub async fn record_fetch(
        &self,
        ws: WorkspaceId,
        source_id: i64,
        now: i64,
        status: u16,
        etag: Option<&str>,
        last_modified: Option<&str>,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE sources SET last_checked_at = ?, next_check_at = ? + every_secs, last_status = ?,
                    last_error = NULL, etag = ?, last_modified = ?
             WHERE workspace_id = ? AND id = ?",
        )
        .bind(now)
        .bind(now)
        .bind(i64::from(status))
        .bind(etag)
        .bind(last_modified)
        .bind(ws)
        .bind(source_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Record a 304 or a failed fetch. Keeps the stored validators.
    pub async fn record_check(
        &self,
        ws: WorkspaceId,
        source_id: i64,
        now: i64,
        status: Option<u16>,
        error: Option<&str>,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE sources SET last_checked_at = ?, next_check_at = ? + every_secs, last_status = ?, last_error = ?
             WHERE workspace_id = ? AND id = ?",
        )
        .bind(now)
        .bind(now)
        .bind(status.map(i64::from))
        .bind(error)
        .bind(ws)
        .bind(source_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_initialized(&self, ws: WorkspaceId, source_id: i64, now: i64) -> Result<()> {
        sqlx::query(
            "UPDATE sources SET initialized_at = COALESCE(initialized_at, ?) WHERE workspace_id = ? AND id = ?",
        )
        .bind(now)
        .bind(ws)
        .bind(source_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn item_exists(&self, ws: WorkspaceId, source_id: i64, key: &str) -> Result<bool> {
        let n: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM items WHERE workspace_id = ? AND source_id = ? AND item_key = ?",
        )
        .bind(ws)
        .bind(source_id)
        .bind(key)
        .fetch_one(&self.pool)
        .await?;
        Ok(n > 0)
    }

    /// Insert an item and its deliveries atomically. Returns `None` if the
    /// item already existed (the unique index decides, not this code).
    #[allow(clippy::too_many_arguments)]
    pub async fn insert_item(
        &self,
        ws: WorkspaceId,
        source_id: i64,
        key: &str,
        item: &FeedItem,
        seeded: bool,
        deliveries: &[NewDelivery],
        now: i64,
    ) -> Result<Option<i64>> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let cats = serde_json::to_string(&item.categories).unwrap_or_else(|_| "[]".into());
        let id: Option<i64> = sqlx::query_scalar(
            "INSERT INTO items (workspace_id, source_id, item_key, guid, link, title, summary, author,
                                categories, image_url, published_at, seen_at, seeded)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (source_id, item_key) DO NOTHING
             RETURNING id",
        )
        .bind(ws)
        .bind(source_id)
        .bind(key)
        .bind(&item.guid)
        .bind(&item.link)
        .bind(&item.title)
        .bind(&item.summary)
        .bind(&item.author)
        .bind(cats)
        .bind(&item.image_url)
        .bind(item.published.map(|p| p.timestamp()))
        .bind(now)
        .bind(seeded)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(item_id) = id else {
            tx.rollback().await?;
            return Ok(None);
        };
        for d in deliveries {
            insert_delivery(&mut tx, ws, item_id, d, now).await?;
        }
        tx.commit().await?;
        Ok(Some(item_id))
    }

    // -----------------------------------------------------------------------
    // Claiming and finishing deliveries
    // -----------------------------------------------------------------------

    /// Claim the next due delivery: one `UPDATE … RETURNING`, so two
    /// processes can never claim the same row.
    pub async fn claim_due(
        &self,
        ws: WorkspaceId,
        owner: &str,
        now: i64,
        lease_secs: i64,
        pipe: Option<&str>,
    ) -> Result<Option<i64>> {
        let id: Option<i64> = sqlx::query_scalar(
            "UPDATE deliveries
             SET state = 'sending', lease_until = ?, lease_owner = ?, send_started_at = NULL, updated_at = ?
             WHERE id = (
                SELECT d.id FROM deliveries d
                JOIN destinations ds ON ds.id = d.destination_id
                JOIN pipes p ON p.id = ds.pipe_id
                WHERE d.workspace_id = ? AND d.state IN ('queued', 'retrying')
                  AND COALESCE(d.next_attempt_at, 0) <= ?
                  AND ds.active = 1 AND p.active = 1
                  AND (? IS NULL OR p.name = ?)
                ORDER BY COALESCE(d.next_attempt_at, 0), d.id
                LIMIT 1)
             AND state IN ('queued', 'retrying')
             RETURNING id",
        )
        .bind(now + lease_secs)
        .bind(owner)
        .bind(now)
        .bind(ws)
        .bind(now)
        .bind(pipe)
        .bind(pipe)
        .fetch_optional(&self.pool)
        .await?;
        Ok(id)
    }

    /// Claim a delivery left in `sending` by a process whose lease expired.
    pub async fn claim_expired(
        &self,
        ws: WorkspaceId,
        owner: &str,
        now: i64,
        lease_secs: i64,
        pipe: Option<&str>,
    ) -> Result<Option<i64>> {
        let id: Option<i64> = sqlx::query_scalar(
            "UPDATE deliveries
             SET lease_until = ?, lease_owner = ?, updated_at = ?
             WHERE id = (
                SELECT d.id FROM deliveries d
                JOIN destinations ds ON ds.id = d.destination_id
                JOIN pipes p ON p.id = ds.pipe_id
                WHERE d.workspace_id = ? AND d.state = 'sending' AND COALESCE(d.lease_until, 0) < ?
                  AND ds.active = 1 AND p.active = 1
                  AND (? IS NULL OR p.name = ?)
                ORDER BY d.id
                LIMIT 1)
             AND state = 'sending' AND COALESCE(lease_until, 0) < ?
             RETURNING id",
        )
        .bind(now + lease_secs)
        .bind(owner)
        .bind(now)
        .bind(ws)
        .bind(now)
        .bind(pipe)
        .bind(pipe)
        .bind(now)
        .fetch_optional(&self.pool)
        .await?;
        Ok(id)
    }

    pub async fn job(&self, ws: WorkspaceId, delivery_id: i64) -> Result<Job> {
        let r = sqlx::query(
            "SELECT d.id AS delivery_id, d.item_id, d.destination_id, p.name AS pipe, ds.name AS destination,
                    ds.platform, ds.account, ds.blocked_until, d.attempt_count, d.text_override, d.text,
                    d.idempotency_key, d.send_started_at,
                    i.guid, i.link, i.title, i.summary, i.author, i.categories, i.image_url, i.published_at
             FROM deliveries d
             JOIN items i ON i.id = d.item_id
             JOIN destinations ds ON ds.id = d.destination_id
             JOIN pipes p ON p.id = ds.pipe_id
             WHERE d.workspace_id = ? AND d.id = ?",
        )
        .bind(ws)
        .bind(delivery_id)
        .fetch_optional(&self.pool)
        .await?
        .ok_or_else(|| CoreError::NotFound(format!("delivery {delivery_id} not found")))?;
        let platform: String = r.try_get("platform")?;
        Ok(Job {
            delivery_id: r.try_get("delivery_id")?,
            item_id: r.try_get("item_id")?,
            destination_id: r.try_get("destination_id")?,
            pipe: r.try_get("pipe")?,
            destination: r.try_get("destination")?,
            platform: parse_platform(&platform)?,
            account: r.try_get("account")?,
            attempt_count: r.try_get("attempt_count")?,
            text_override: r.try_get("text_override")?,
            text: r.try_get("text")?,
            idempotency_key: r.try_get("idempotency_key")?,
            send_started_at: r.try_get("send_started_at")?,
            blocked_until: r.try_get("blocked_until")?,
            item: item_from_row(&r)?,
        })
    }

    /// Note that the request is about to go out. From here on an interrupted
    /// send must be checked against the platform before resending.
    pub async fn mark_send_started(
        &self,
        ws: WorkspaceId,
        delivery_id: i64,
        owner: &str,
        text: &str,
        now: i64,
    ) -> Result<bool> {
        let r = sqlx::query(
            "UPDATE deliveries SET send_started_at = ?, text = ?, updated_at = ?
             WHERE workspace_id = ? AND id = ? AND state = 'sending' AND lease_owner = ?",
        )
        .bind(now)
        .bind(text)
        .bind(now)
        .bind(ws)
        .bind(delivery_id)
        .bind(owner)
        .execute(&self.pool)
        .await?;
        Ok(r.rows_affected() == 1)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn finish_posted(
        &self,
        ws: WorkspaceId,
        delivery_id: i64,
        owner: &str,
        remote_id: &str,
        remote_url: Option<&str>,
        count_attempt: bool,
        now: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE deliveries SET state = 'posted', remote_id = ?, remote_url = ?, posted_at = ?,
                    attempt_count = attempt_count + ?, lease_until = NULL, lease_owner = NULL,
                    send_started_at = NULL, last_error = NULL, next_attempt_at = NULL, updated_at = ?
             WHERE workspace_id = ? AND id = ? AND state = 'sending' AND lease_owner = ?",
        )
        .bind(remote_id)
        .bind(remote_url)
        .bind(now)
        .bind(i64::from(count_attempt))
        .bind(now)
        .bind(ws)
        .bind(delivery_id)
        .bind(owner)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Schedule a retry. `count_attempt` is false for deferrals (budget,
    /// rate-limit block, interrupted send that never went out).
    #[allow(clippy::too_many_arguments)]
    pub async fn finish_retry(
        &self,
        ws: WorkspaceId,
        delivery_id: i64,
        owner: &str,
        next_at: i64,
        error: Option<&str>,
        count_attempt: bool,
        now: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE deliveries SET
                attempt_count = attempt_count + ?,
                state = CASE WHEN attempt_count + ? > 0 THEN 'retrying' ELSE 'queued' END,
                next_attempt_at = ?, last_error = COALESCE(?, last_error),
                lease_until = NULL, lease_owner = NULL, send_started_at = NULL, updated_at = ?
             WHERE workspace_id = ? AND id = ? AND state = 'sending' AND lease_owner = ?",
        )
        .bind(i64::from(count_attempt))
        .bind(i64::from(count_attempt))
        .bind(next_at)
        .bind(error)
        .bind(now)
        .bind(ws)
        .bind(delivery_id)
        .bind(owner)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn finish_terminal(
        &self,
        ws: WorkspaceId,
        delivery_id: i64,
        owner: &str,
        state: DeliveryState,
        reason: &str,
        count_attempt: bool,
        now: i64,
    ) -> Result<()> {
        debug_assert!(matches!(
            state,
            DeliveryState::Failed | DeliveryState::Skipped
        ));
        sqlx::query(
            "UPDATE deliveries SET state = ?, last_error = ?, attempt_count = attempt_count + ?,
                    lease_until = NULL, lease_owner = NULL, send_started_at = NULL,
                    next_attempt_at = NULL, updated_at = ?
             WHERE workspace_id = ? AND id = ? AND state = 'sending' AND lease_owner = ?",
        )
        .bind(state.as_str())
        .bind(reason)
        .bind(i64::from(count_attempt))
        .bind(now)
        .bind(ws)
        .bind(delivery_id)
        .bind(owner)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// The outcome of a send is unknown: keep it in `sending` with an expired
    /// lease so the next claim checks the platform first.
    pub async fn finish_uncertain(
        &self,
        ws: WorkspaceId,
        delivery_id: i64,
        owner: &str,
        error: &str,
        now: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE deliveries SET lease_until = ?, lease_owner = NULL, last_error = ?,
                    attempt_count = attempt_count + 1, updated_at = ?
             WHERE workspace_id = ? AND id = ? AND state = 'sending' AND lease_owner = ?",
        )
        .bind(now - 1)
        .bind(error)
        .bind(now)
        .bind(ws)
        .bind(delivery_id)
        .bind(owner)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Release every lease held by `owner` for deliveries that never started
    /// sending (used at shutdown). Returns how many were released.
    pub async fn release_owned(&self, ws: WorkspaceId, owner: &str, now: i64) -> Result<u64> {
        let r = sqlx::query(
            "UPDATE deliveries SET
                state = CASE WHEN attempt_count > 0 THEN 'retrying' ELSE 'queued' END,
                lease_until = NULL, lease_owner = NULL, updated_at = ?
             WHERE workspace_id = ? AND state = 'sending' AND lease_owner = ? AND send_started_at IS NULL",
        )
        .bind(now)
        .bind(ws)
        .bind(owner)
        .execute(&self.pool)
        .await?;
        Ok(r.rows_affected())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn record_attempt(
        &self,
        ws: WorkspaceId,
        delivery_id: i64,
        started_at: i64,
        finished_at: i64,
        http_status: Option<u16>,
        outcome: &str,
        error: Option<&str>,
        next_retry_at: Option<i64>,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO attempts (workspace_id, delivery_id, started_at, finished_at, http_status, outcome, error, next_retry_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(ws)
        .bind(delivery_id)
        .bind(started_at)
        .bind(finished_at)
        .bind(http_status.map(i64::from))
        .bind(outcome)
        .bind(error)
        .bind(next_retry_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Never send to this destination before `until` (from a 429).
    pub async fn block_destination(
        &self,
        ws: WorkspaceId,
        destination_id: i64,
        until: i64,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE destinations SET blocked_until = MAX(COALESCE(blocked_until, 0), ?)
             WHERE workspace_id = ? AND id = ?",
        )
        .bind(until)
        .bind(ws)
        .bind(destination_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Earliest time something is due: a queued or retrying delivery.
    pub async fn next_delivery_due(
        &self,
        ws: WorkspaceId,
        pipe: Option<&str>,
    ) -> Result<Option<i64>> {
        let t: Option<i64> = sqlx::query_scalar(
            "SELECT MIN(MAX(COALESCE(d.next_attempt_at, 0), COALESCE(ds.blocked_until, 0)))
             FROM deliveries d
             JOIN destinations ds ON ds.id = d.destination_id
             JOIN pipes p ON p.id = ds.pipe_id
             WHERE d.workspace_id = ? AND d.state IN ('queued', 'retrying')
               AND ds.active = 1 AND p.active = 1 AND (? IS NULL OR p.name = ?)",
        )
        .bind(ws)
        .bind(pipe)
        .bind(pipe)
        .fetch_one(&self.pool)
        .await?;
        Ok(t)
    }

    /// Due deliveries, without claiming them (for `--dry-run`).
    pub async fn due_deliveries(
        &self,
        ws: WorkspaceId,
        now: i64,
        pipe: Option<&str>,
    ) -> Result<Vec<i64>> {
        let ids: Vec<i64> = sqlx::query_scalar(
            "SELECT d.id FROM deliveries d
             JOIN destinations ds ON ds.id = d.destination_id
             JOIN pipes p ON p.id = ds.pipe_id
             WHERE d.workspace_id = ? AND d.state IN ('queued', 'retrying')
               AND COALESCE(d.next_attempt_at, 0) <= ? AND ds.active = 1 AND p.active = 1
               AND (? IS NULL OR p.name = ?)
             ORDER BY COALESCE(d.next_attempt_at, 0), d.id",
        )
        .bind(ws)
        .bind(now)
        .bind(pipe)
        .bind(pipe)
        .fetch_all(&self.pool)
        .await?;
        Ok(ids)
    }

    // -----------------------------------------------------------------------
    // Budgets
    // -----------------------------------------------------------------------

    /// Reserve X spend for a delivery, only if it keeps this month's total
    /// within `cap`. Atomic, so two processes cannot both overspend.
    #[allow(clippy::too_many_arguments)]
    pub async fn reserve_x_spend(
        &self,
        ws: WorkspaceId,
        destination_id: i64,
        delivery_id: i64,
        cost: f64,
        cap: f64,
        month_start: i64,
        now: i64,
    ) -> Result<Reservation> {
        let r = sqlx::query(
            "INSERT INTO budget_events (workspace_id, destination_id, account, kind, amount, delivery_id, created_at)
             SELECT ?, ?, '', 'x_spend', ?, ?, ?
             WHERE (SELECT COALESCE(SUM(amount), 0) FROM budget_events
                    WHERE workspace_id = ? AND destination_id = ? AND kind = 'x_spend' AND created_at >= ?) + ? <= ? + 0.0000001",
        )
        .bind(ws)
        .bind(destination_id)
        .bind(cost)
        .bind(delivery_id)
        .bind(now)
        .bind(ws)
        .bind(destination_id)
        .bind(month_start)
        .bind(cost)
        .bind(cap)
        .execute(&self.pool)
        .await?;
        if r.rows_affected() == 1 {
            Ok(Reservation::Reserved)
        } else {
            let used = self.x_spent(ws, destination_id, month_start).await?;
            Ok(Reservation::Exhausted { until: None, used })
        }
    }

    pub async fn x_spent(&self, ws: WorkspaceId, destination_id: i64, since: i64) -> Result<f64> {
        let v: f64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(amount), 0.0) FROM budget_events
             WHERE workspace_id = ? AND destination_id = ? AND kind = 'x_spend' AND created_at >= ?",
        )
        .bind(ws)
        .bind(destination_id)
        .bind(since)
        .fetch_one(&self.pool)
        .await?;
        Ok(v)
    }

    /// Reserve Bluesky write points for an account if both the hourly and
    /// daily windows have room.
    pub async fn reserve_bsky_points(
        &self,
        ws: WorkspaceId,
        destination_id: i64,
        account: &str,
        delivery_id: i64,
        points: f64,
        now: i64,
    ) -> Result<Reservation> {
        use crate::budget::{BSKY_POINTS_PER_DAY, BSKY_POINTS_PER_HOUR};
        let r = sqlx::query(
            "INSERT INTO budget_events (workspace_id, destination_id, account, kind, amount, delivery_id, created_at)
             SELECT ?, ?, ?, 'bsky_points', ?, ?, ?
             WHERE (SELECT COALESCE(SUM(amount), 0) FROM budget_events
                    WHERE workspace_id = ? AND kind = 'bsky_points' AND account = ? AND created_at > ?) + ? <= ?
               AND (SELECT COALESCE(SUM(amount), 0) FROM budget_events
                    WHERE workspace_id = ? AND kind = 'bsky_points' AND account = ? AND created_at > ?) + ? <= ?",
        )
        .bind(ws)
        .bind(destination_id)
        .bind(account)
        .bind(points)
        .bind(delivery_id)
        .bind(now)
        .bind(ws)
        .bind(account)
        .bind(now - 3600)
        .bind(points)
        .bind(BSKY_POINTS_PER_HOUR)
        .bind(ws)
        .bind(account)
        .bind(now - 86_400)
        .bind(points)
        .bind(BSKY_POINTS_PER_DAY)
        .execute(&self.pool)
        .await?;
        if r.rows_affected() == 1 {
            return Ok(Reservation::Reserved);
        }
        let hour = self.bsky_points(ws, account, now - 3600).await?;
        let (window, used) = if hour + points > BSKY_POINTS_PER_HOUR {
            (3600, hour)
        } else {
            (86_400, self.bsky_points(ws, account, now - 86_400).await?)
        };
        let oldest: Option<i64> = sqlx::query_scalar(
            "SELECT MIN(created_at) FROM budget_events
             WHERE workspace_id = ? AND kind = 'bsky_points' AND account = ? AND created_at > ?",
        )
        .bind(ws)
        .bind(account)
        .bind(now - window)
        .fetch_one(&self.pool)
        .await?;
        Ok(Reservation::Exhausted {
            until: oldest.map(|t| t + window + 1),
            used,
        })
    }

    pub async fn bsky_points(&self, ws: WorkspaceId, account: &str, since: i64) -> Result<f64> {
        let v: f64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(amount), 0.0) FROM budget_events
             WHERE workspace_id = ? AND kind = 'bsky_points' AND account = ? AND created_at > ?",
        )
        .bind(ws)
        .bind(account)
        .bind(since)
        .fetch_one(&self.pool)
        .await?;
        Ok(v)
    }

    /// Undo a reservation when the send definitely did not happen.
    pub async fn cancel_reservations(
        &self,
        ws: WorkspaceId,
        delivery_id: i64,
        since: i64,
    ) -> Result<()> {
        sqlx::query(
            "DELETE FROM budget_events WHERE workspace_id = ? AND delivery_id = ? AND created_at >= ?",
        )
        .bind(ws)
        .bind(delivery_id)
        .bind(since)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Posts made to a Threads account in the last 24 hours.
    pub async fn threads_posts_24h(&self, ws: WorkspaceId, account: &str, now: i64) -> Result<i64> {
        let n: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM deliveries d JOIN destinations ds ON ds.id = d.destination_id
             WHERE d.workspace_id = ? AND ds.platform = 'threads' AND ds.account = ?
               AND d.state = 'posted' AND d.posted_at > ?",
        )
        .bind(ws)
        .bind(account)
        .bind(now - 86_400)
        .fetch_one(&self.pool)
        .await?;
        Ok(n)
    }

    // -----------------------------------------------------------------------
    // Reporting
    // -----------------------------------------------------------------------

    pub async fn log(&self, ws: WorkspaceId, f: &LogFilter) -> Result<Vec<DeliveryRow>> {
        let state = f.state.map(|s| s.as_str());
        let rows = sqlx::query(
            "SELECT d.id, d.item_id, p.name AS pipe, ds.name AS destination, ds.platform, d.state,
                    i.title, i.link, d.attempt_count, d.next_attempt_at, d.last_error, d.remote_url,
                    d.text, d.created_at, d.updated_at, d.posted_at
             FROM deliveries d
             JOIN items i ON i.id = d.item_id
             JOIN destinations ds ON ds.id = d.destination_id
             JOIN pipes p ON p.id = ds.pipe_id
             WHERE d.workspace_id = ? AND (? IS NULL OR d.state = ?) AND (? IS NULL OR p.name = ?)
             ORDER BY d.updated_at DESC, d.id DESC
             LIMIT ?",
        )
        .bind(ws)
        .bind(state)
        .bind(state)
        .bind(&f.pipe)
        .bind(&f.pipe)
        .bind(if f.limit > 0 { f.limit } else { 50 })
        .fetch_all(&self.pool)
        .await?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            let id: i64 = r.try_get("id")?;
            out.push(DeliveryRow {
                id,
                item_id: r.try_get("item_id")?,
                pipe: r.try_get("pipe")?,
                destination: r.try_get("destination")?,
                platform: r.try_get("platform")?,
                state: r.try_get("state")?,
                title: r.try_get("title")?,
                link: r.try_get("link")?,
                attempt_count: r.try_get("attempt_count")?,
                next_attempt_at: r.try_get("next_attempt_at")?,
                last_error: r.try_get("last_error")?,
                remote_url: r.try_get("remote_url")?,
                text: r.try_get("text")?,
                created_at: r.try_get("created_at")?,
                updated_at: r.try_get("updated_at")?,
                posted_at: r.try_get("posted_at")?,
                attempts: self.attempts(ws, id).await?,
            });
        }
        Ok(out)
    }

    pub async fn attempts(&self, ws: WorkspaceId, delivery_id: i64) -> Result<Vec<AttemptRow>> {
        let rows = sqlx::query(
            "SELECT started_at, finished_at, http_status, outcome, error, next_retry_at
             FROM attempts WHERE workspace_id = ? AND delivery_id = ? ORDER BY id",
        )
        .bind(ws)
        .bind(delivery_id)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                Ok(AttemptRow {
                    started_at: r.try_get("started_at")?,
                    finished_at: r.try_get("finished_at")?,
                    http_status: r.try_get("http_status")?,
                    outcome: r.try_get("outcome")?,
                    error: r.try_get("error")?,
                    next_retry_at: r.try_get("next_retry_at")?,
                })
            })
            .collect()
    }

    pub async fn delivery_counts(
        &self,
        ws: WorkspaceId,
        pipe_id: i64,
        now: i64,
    ) -> Result<DeliveryCounts> {
        let items_24h: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM items i JOIN sources s ON s.id = i.source_id
             WHERE i.workspace_id = ? AND s.pipe_id = ? AND i.seen_at > ? AND i.seeded = 0",
        )
        .bind(ws)
        .bind(pipe_id)
        .bind(now - 86_400)
        .fetch_one(&self.pool)
        .await?;
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT d.state, COUNT(*) FROM deliveries d JOIN destinations ds ON ds.id = d.destination_id
             WHERE d.workspace_id = ? AND ds.pipe_id = ? AND d.state != 'posted'
             GROUP BY d.state",
        )
        .bind(ws)
        .bind(pipe_id)
        .fetch_all(&self.pool)
        .await?;
        let posted_24h: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM deliveries d JOIN destinations ds ON ds.id = d.destination_id
             WHERE d.workspace_id = ? AND ds.pipe_id = ? AND d.state = 'posted' AND d.posted_at > ?",
        )
        .bind(ws)
        .bind(pipe_id)
        .bind(now - 86_400)
        .fetch_one(&self.pool)
        .await?;
        let mut c = DeliveryCounts {
            items_24h,
            posted_24h,
            ..Default::default()
        };
        for (state, n) in rows {
            match state.as_str() {
                "queued" => c.queued = n,
                "sending" => c.sending = n,
                "retrying" => c.retrying = n,
                "failed" => c.failed = n,
                "pending_review" => c.pending_review = n,
                _ => {}
            }
        }
        Ok(c)
    }

    pub async fn destinations(&self, ws: WorkspaceId, pipe_id: i64) -> Result<Vec<DestinationRow>> {
        let rows = sqlx::query(
            "SELECT ds.id, p.name AS pipe, ds.name, ds.platform, ds.account, ds.active, ds.blocked_until
             FROM destinations ds JOIN pipes p ON p.id = ds.pipe_id
             WHERE ds.workspace_id = ? AND ds.pipe_id = ? ORDER BY ds.id",
        )
        .bind(ws)
        .bind(pipe_id)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                let platform: String = r.try_get("platform")?;
                Ok(DestinationRow {
                    id: r.try_get("id")?,
                    pipe: r.try_get("pipe")?,
                    name: r.try_get("name")?,
                    platform: parse_platform(&platform)?,
                    account: r.try_get("account")?,
                    active: r.try_get("active")?,
                    blocked_until: r.try_get("blocked_until")?,
                })
            })
            .collect()
    }

    // -----------------------------------------------------------------------
    // Review, retry, backfill
    // -----------------------------------------------------------------------

    pub async fn review_list(
        &self,
        ws: WorkspaceId,
        pipe: Option<&str>,
    ) -> Result<Vec<ReviewItem>> {
        let rows = sqlx::query(
            "SELECT i.id AS item_id, p.name AS pipe, i.title, i.link, i.published_at,
                    d.id AS delivery_id, ds.name AS destination, ds.platform, d.text_override
             FROM deliveries d
             JOIN items i ON i.id = d.item_id
             JOIN destinations ds ON ds.id = d.destination_id
             JOIN pipes p ON p.id = ds.pipe_id
             WHERE d.workspace_id = ? AND d.state = 'pending_review' AND (? IS NULL OR p.name = ?)
             ORDER BY i.id, ds.id",
        )
        .bind(ws)
        .bind(pipe)
        .bind(pipe)
        .fetch_all(&self.pool)
        .await?;
        let mut out: Vec<ReviewItem> = Vec::new();
        for r in rows {
            let item_id: i64 = r.try_get("item_id")?;
            let dest = ReviewDestination {
                delivery_id: r.try_get("delivery_id")?,
                destination: r.try_get("destination")?,
                platform: r.try_get("platform")?,
                text_override: r.try_get("text_override")?,
            };
            match out.last_mut() {
                Some(last) if last.item_id == item_id => last.destinations.push(dest),
                _ => out.push(ReviewItem {
                    item_id,
                    pipe: r.try_get("pipe")?,
                    title: r.try_get("title")?,
                    link: r.try_get("link")?,
                    published_at: r.try_get("published_at")?,
                    destinations: vec![dest],
                }),
            }
        }
        Ok(out)
    }

    /// Approve an item's `pending_review` deliveries, applying edited texts
    /// keyed by destination name. Returns the number of deliveries queued.
    pub async fn review_approve(
        &self,
        ws: WorkspaceId,
        item_id: i64,
        edits: &HashMap<String, String>,
        now: i64,
    ) -> Result<u64> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let pending: Vec<(i64, String)> = sqlx::query_as(
            "SELECT d.id, ds.name FROM deliveries d JOIN destinations ds ON ds.id = d.destination_id
             WHERE d.workspace_id = ? AND d.item_id = ? AND d.state = 'pending_review'",
        )
        .bind(ws)
        .bind(item_id)
        .fetch_all(&mut *tx)
        .await?;
        if pending.is_empty() {
            return Err(CoreError::NotFound(format!(
                "item {item_id} has nothing waiting for review"
            )));
        }
        for name in edits.keys() {
            if !pending.iter().any(|(_, n)| n == name) {
                let names: Vec<&str> = pending.iter().map(|(_, n)| n.as_str()).collect();
                return Err(CoreError::Invalid(format!(
                    "item {item_id} has no destination `{name}` waiting for review (waiting: {})",
                    names.join(", ")
                )));
            }
        }
        for (id, name) in &pending {
            sqlx::query(
                "UPDATE deliveries SET state = 'queued', next_attempt_at = ?, updated_at = ?,
                        text_override = COALESCE(?, text_override)
                 WHERE workspace_id = ? AND id = ? AND state = 'pending_review'",
            )
            .bind(now)
            .bind(now)
            .bind(edits.get(name))
            .bind(ws)
            .bind(id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(pending.len() as u64)
    }

    pub async fn review_skip(&self, ws: WorkspaceId, item_id: i64, now: i64) -> Result<u64> {
        let r = sqlx::query(
            "UPDATE deliveries SET state = 'skipped', last_error = 'skipped in review', updated_at = ?
             WHERE workspace_id = ? AND item_id = ? AND state = 'pending_review'",
        )
        .bind(now)
        .bind(ws)
        .bind(item_id)
        .execute(&self.pool)
        .await?;
        if r.rows_affected() == 0 {
            return Err(CoreError::NotFound(format!(
                "item {item_id} has nothing waiting for review"
            )));
        }
        Ok(r.rows_affected())
    }

    /// Requeue one delivery right away.
    pub async fn retry_delivery(&self, ws: WorkspaceId, delivery_id: i64, now: i64) -> Result<()> {
        let r = sqlx::query(
            "UPDATE deliveries SET state = 'queued', attempt_count = 0, next_attempt_at = ?, updated_at = ?
             WHERE workspace_id = ? AND id = ? AND state IN ('failed', 'retrying', 'skipped')",
        )
        .bind(now)
        .bind(now)
        .bind(ws)
        .bind(delivery_id)
        .execute(&self.pool)
        .await?;
        if r.rows_affected() == 1 {
            return Ok(());
        }
        let state: Option<String> =
            sqlx::query_scalar("SELECT state FROM deliveries WHERE workspace_id = ? AND id = ?")
                .bind(ws)
                .bind(delivery_id)
                .fetch_optional(&self.pool)
                .await?;
        match state {
            None => Err(CoreError::NotFound(format!(
                "delivery {delivery_id} not found"
            ))),
            Some(s) => Err(CoreError::Invalid(format!(
                "delivery {delivery_id} is {s}; only failed, retrying or skipped deliveries can be retried"
            ))),
        }
    }

    /// Requeue every failed delivery (optionally in one pipe).
    pub async fn retry_failed(&self, ws: WorkspaceId, pipe: Option<&str>, now: i64) -> Result<u64> {
        let r = sqlx::query(
            "UPDATE deliveries SET state = 'queued', attempt_count = 0, next_attempt_at = ?, updated_at = ?
             WHERE workspace_id = ? AND state = 'failed' AND destination_id IN (
                SELECT ds.id FROM destinations ds JOIN pipes p ON p.id = ds.pipe_id
                WHERE ds.workspace_id = ? AND (? IS NULL OR p.name = ?))",
        )
        .bind(now)
        .bind(now)
        .bind(ws)
        .bind(ws)
        .bind(pipe)
        .bind(pipe)
        .execute(&self.pool)
        .await?;
        Ok(r.rows_affected())
    }

    /// The newest `n` items of a source that safe start marked as seen and
    /// that have no deliveries yet.
    pub async fn backfill_candidates(
        &self,
        ws: WorkspaceId,
        source_id: i64,
        n: i64,
    ) -> Result<Vec<ItemSummary>> {
        let rows = sqlx::query(
            "SELECT i.id, i.title, i.link, i.published_at FROM items i
             WHERE i.workspace_id = ? AND i.source_id = ? AND i.seeded = 1
               AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.item_id = i.id)
             ORDER BY COALESCE(i.published_at, 0) DESC, i.id ASC
             LIMIT ?",
        )
        .bind(ws)
        .bind(source_id)
        .bind(n)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                Ok(ItemSummary {
                    item_id: r.try_get("id")?,
                    title: r.try_get("title")?,
                    link: r.try_get("link")?,
                    published_at: r.try_get("published_at")?,
                })
            })
            .collect()
    }

    /// Create deliveries for existing items. Returns how many were created.
    pub async fn create_deliveries(
        &self,
        ws: WorkspaceId,
        item_ids: &[i64],
        deliveries: &[NewDelivery],
        now: i64,
    ) -> Result<u64> {
        let mut tx = self.pool.begin_with("BEGIN IMMEDIATE").await?;
        let mut n = 0;
        for item_id in item_ids {
            for d in deliveries {
                n += insert_delivery(&mut tx, ws, *item_id, d, now).await?;
            }
        }
        tx.commit().await?;
        Ok(n)
    }

    pub async fn items_of_source(&self, ws: WorkspaceId, source_id: i64) -> Result<i64> {
        let n: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM items WHERE workspace_id = ? AND source_id = ?",
        )
        .bind(ws)
        .bind(source_id)
        .fetch_one(&self.pool)
        .await?;
        Ok(n)
    }

    // -----------------------------------------------------------------------
    // Credentials
    // -----------------------------------------------------------------------

    pub async fn credential_put(
        &self,
        ws: WorkspaceId,
        name: &str,
        platform: Platform,
        nonce: &[u8],
        ciphertext: &[u8],
        now: i64,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO credentials (workspace_id, name, platform, nonce, ciphertext, created_at, updated_at)
             VALUES (?, ?, ?, ?, ?, ?, ?)
             ON CONFLICT (workspace_id, name) DO UPDATE SET
                platform = excluded.platform, nonce = excluded.nonce,
                ciphertext = excluded.ciphertext, updated_at = excluded.updated_at",
        )
        .bind(ws)
        .bind(name)
        .bind(platform.as_str())
        .bind(nonce)
        .bind(ciphertext)
        .bind(now)
        .bind(now)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn credential_list(&self, ws: WorkspaceId) -> Result<Vec<CredentialInfo>> {
        let rows = sqlx::query(
            "SELECT name, platform, created_at, updated_at FROM credentials WHERE workspace_id = ? ORDER BY name",
        )
        .bind(ws)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                Ok(CredentialInfo {
                    name: r.try_get("name")?,
                    platform: r.try_get("platform")?,
                    created_at: r.try_get("created_at")?,
                    updated_at: r.try_get("updated_at")?,
                })
            })
            .collect()
    }

    pub async fn credential_rows(&self, ws: WorkspaceId) -> Result<Vec<CredentialRow>> {
        let rows = sqlx::query(
            "SELECT name, platform, nonce, ciphertext FROM credentials WHERE workspace_id = ? ORDER BY name",
        )
        .bind(ws)
        .fetch_all(&self.pool)
        .await?;
        rows.iter()
            .map(|r| {
                let platform: String = r.try_get("platform")?;
                Ok(CredentialRow {
                    name: r.try_get("name")?,
                    platform: parse_platform(&platform)?,
                    nonce: r.try_get("nonce")?,
                    ciphertext: r.try_get("ciphertext")?,
                })
            })
            .collect()
    }

    pub async fn credential_delete(&self, ws: WorkspaceId, name: &str) -> Result<bool> {
        let r = sqlx::query("DELETE FROM credentials WHERE workspace_id = ? AND name = ?")
            .bind(ws)
            .bind(name)
            .execute(&self.pool)
            .await?;
        Ok(r.rows_affected() > 0)
    }

    /// Pipe ids by name (active and inactive).
    pub async fn pipe_ids(&self, ws: WorkspaceId) -> Result<HashMap<String, i64>> {
        let rows: Vec<(String, i64)> =
            sqlx::query_as("SELECT name, id FROM pipes WHERE workspace_id = ?")
                .bind(ws)
                .fetch_all(&self.pool)
                .await?;
        Ok(rows.into_iter().collect())
    }

    /// Test helper and maintenance: force a delivery's timing fields.
    pub async fn set_delivery_times(
        &self,
        ws: WorkspaceId,
        delivery_id: i64,
        next_attempt_at: Option<i64>,
        lease_until: Option<i64>,
    ) -> Result<()> {
        sqlx::query(
            "UPDATE deliveries SET next_attempt_at = COALESCE(?, next_attempt_at),
                    lease_until = COALESCE(?, lease_until)
             WHERE workspace_id = ? AND id = ?",
        )
        .bind(next_attempt_at)
        .bind(lease_until)
        .bind(ws)
        .bind(delivery_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Count deliveries per state (all pipes).
    pub async fn state_counts(&self, ws: WorkspaceId) -> Result<HashMap<String, i64>> {
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT state, COUNT(*) FROM deliveries WHERE workspace_id = ? GROUP BY state",
        )
        .bind(ws)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows.into_iter().collect())
    }
}

async fn insert_delivery(
    tx: &mut sqlx::Transaction<'static, sqlx::Sqlite>,
    ws: WorkspaceId,
    item_id: i64,
    d: &NewDelivery,
    now: i64,
) -> Result<u64> {
    let r = sqlx::query(
        "INSERT INTO deliveries (workspace_id, item_id, destination_id, state, idempotency_key,
                                 next_attempt_at, last_error, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT (item_id, destination_id) DO NOTHING",
    )
    .bind(ws)
    .bind(item_id)
    .bind(d.destination_id)
    .bind(d.state.as_str())
    .bind(random_key())
    .bind(now)
    .bind(&d.note)
    .bind(now)
    .bind(now)
    .execute(&mut **tx)
    .await?;
    Ok(r.rows_affected())
}
