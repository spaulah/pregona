//! The engine: poll feeds, create deliveries, send them.
//!
//! Front ends (the CLI now, the server in phase 2) load config, build an
//! [`Engine`] and call [`Engine::run_cycle`]; they never touch SQL or adapters
//! directly.

use crate::adapter::{Adapter, AdapterFactory, Lookup, OutgoingPost, SendError};
use crate::backoff::{self, Next};
use crate::budget;
use crate::config::{
    CredentialSet, PipeConfig, PipeFile, ResolvedTarget, TargetConfig, resolve_feed_url,
    resolve_target,
};
use crate::dedupe::item_key;
use crate::feed::{self, FeedItem, FetchResult};
use crate::platform::Platform;
use crate::store::{
    DeliveryCounts, DeliveryState, DestinationRow, Job, NewDelivery, Reservation, SourceRow, Store,
    SyncedPipe, WorkspaceId,
};
use crate::template::ItemContext;
use crate::text::{self, Fitted};
use crate::time::{month_start, now};
use crate::{CoreError, Result};
use serde::Serialize;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

/// How long a claim is valid.
pub const LEASE_SECS: i64 = 60;
/// Upper bound for one send, including card fetches and uploads. Shorter
/// than the lease so a live process always finishes before its lease ends.
pub const SEND_TIMEOUT: Duration = Duration::from_secs(45);
/// Items published this long before a pipe's first run are never posted,
/// even if they show up in the feed later (a guid change, a reordered feed).
pub const AGE_GUARD_SECS: i64 = 86_400;
/// When Threads reports its quota used up, check again after this long.
pub const THREADS_WAIT_SECS: i64 = 3600;

/// A pipe ready to run.
#[derive(Debug, Clone)]
pub struct PipeRuntime {
    pub config: PipeConfig,
    pub feed_url: String,
    pub synced: SyncedPipe,
    /// Resolved targets by destination id.
    pub targets: HashMap<i64, ResolvedTarget>,
}

#[derive(Debug, Clone, Default)]
pub struct RunOptions {
    /// Only this pipe.
    pub pipe: Option<String>,
    /// Poll feeds even if they are not due yet.
    pub force_poll: bool,
}

/// What happened during one cycle. Drives the CLI output and exit code.
#[derive(Debug, Clone, Default, Serialize)]
pub struct RunReport {
    pub feeds_checked: usize,
    pub feeds_not_modified: usize,
    pub feed_errors: Vec<FeedFailure>,
    pub safe_starts: Vec<SafeStart>,
    pub new_items: usize,
    pub deliveries_created: usize,
    pub posted: Vec<SentSummary>,
    pub retrying: Vec<SentSummary>,
    pub failed: Vec<SentSummary>,
    pub skipped: Vec<SentSummary>,
    pub deferred: usize,
    pub recovered: usize,
    pub warnings: Vec<String>,
    /// The cycle stopped early because shutdown was requested.
    pub interrupted: bool,
}

impl RunReport {
    /// 0 OK, 2 a delivery failed permanently, 3 a feed failed.
    pub fn exit_code(&self) -> i32 {
        if !self.failed.is_empty() {
            2
        } else if !self.feed_errors.is_empty() {
            3
        } else {
            0
        }
    }

    fn warn(&mut self, msg: String) {
        if !self.warnings.contains(&msg) {
            self.warnings.push(msg);
        }
    }

    pub fn merge(&mut self, other: RunReport) {
        self.feeds_checked += other.feeds_checked;
        self.feeds_not_modified += other.feeds_not_modified;
        self.feed_errors.extend(other.feed_errors);
        self.safe_starts.extend(other.safe_starts);
        self.new_items += other.new_items;
        self.deliveries_created += other.deliveries_created;
        self.posted.extend(other.posted);
        self.retrying.extend(other.retrying);
        self.failed.extend(other.failed);
        self.skipped.extend(other.skipped);
        self.deferred += other.deferred;
        self.recovered += other.recovered;
        for w in other.warnings {
            self.warn(w);
        }
        self.interrupted |= other.interrupted;
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct FeedFailure {
    pub pipe: String,
    pub error: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SafeStart {
    pub pipe: String,
    pub items_marked: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct SentSummary {
    pub delivery_id: i64,
    pub pipe: String,
    pub destination: String,
    pub platform: Platform,
    pub title: String,
    pub detail: Option<String>,
    pub next_attempt_at: Option<i64>,
}

/// Problems that stop a config from loading.
#[derive(Debug, Clone, Default)]
pub struct LoadErrors(pub Vec<String>);

impl std::fmt::Display for LoadErrors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.join("\n"))
    }
}

pub struct Engine {
    store: Store,
    ws: WorkspaceId,
    factory: Arc<dyn AdapterFactory>,
    feed_client: reqwest::Client,
    owner: String,
    pipes: Vec<PipeRuntime>,
    adapters: tokio::sync::Mutex<HashMap<i64, Arc<dyn Adapter>>>,
}

impl Engine {
    pub fn new(store: Store, ws: WorkspaceId, factory: Arc<dyn AdapterFactory>) -> Self {
        Engine {
            store,
            ws,
            factory,
            feed_client: crate::http::client(),
            owner: lease_owner_id(),
            pipes: Vec::new(),
            adapters: tokio::sync::Mutex::new(HashMap::new()),
        }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }

    pub fn pipes(&self) -> &[PipeRuntime] {
        &self.pipes
    }

    /// Resolve and sync the config. On error nothing is changed, so a running
    /// `watch` keeps its last good config.
    pub async fn load(
        &mut self,
        files: &[PipeFile],
        env: &dyn Fn(&str) -> Option<String>,
        credentials: &CredentialSet,
    ) -> std::result::Result<(), LoadErrors> {
        self.load_inner(files, env, credentials, true).await
    }

    /// Like [`Engine::load`], but leaves pipes that are not in `files` alone.
    /// Used when working on one pipe (`run --pipe`, `backfill`).
    pub async fn load_only(
        &mut self,
        files: &[PipeFile],
        env: &dyn Fn(&str) -> Option<String>,
        credentials: &CredentialSet,
    ) -> std::result::Result<(), LoadErrors> {
        self.load_inner(files, env, credentials, false).await
    }

    async fn load_inner(
        &mut self,
        files: &[PipeFile],
        env: &dyn Fn(&str) -> Option<String>,
        credentials: &CredentialSet,
        deactivate_others: bool,
    ) -> std::result::Result<(), LoadErrors> {
        let mut errors = Vec::new();
        let mut resolved = Vec::new();
        for f in files.iter().filter(|f| f.pipe.enabled) {
            let p = &f.pipe;
            let feed_url = match resolve_feed_url(p, env) {
                Ok(u) => Some(u),
                Err(e) => {
                    errors.push(format!(
                        "{}: pipe `{}` source: {e}",
                        f.path.display(),
                        p.name
                    ));
                    None
                }
            };
            let mut targets = Vec::new();
            for t in &p.targets {
                match resolve_target(p, t, env, credentials) {
                    Ok(r) => targets.push(r),
                    Err(e) => errors.push(format!(
                        "{}: pipe `{}` target `{}`: {e}",
                        f.path.display(),
                        p.name,
                        t.name
                    )),
                }
            }
            if let Some(url) = feed_url {
                resolved.push((p.clone(), url, targets));
            }
        }
        if !errors.is_empty() {
            return Err(LoadErrors(errors));
        }

        let ts = now();
        let mut pipes = Vec::new();
        for (config, feed_url, targets) in resolved {
            let target_rows: Vec<(String, Platform, String)> = targets
                .iter()
                .map(|t| (t.name.clone(), t.platform, t.account()))
                .collect();
            let synced = self
                .store
                .sync_pipe(
                    self.ws,
                    &config.name,
                    config.review,
                    &feed_url,
                    config.source.every.0.as_secs() as i64,
                    &target_rows,
                    ts,
                )
                .await
                .map_err(|e| LoadErrors(vec![e.to_string()]))?;
            let by_id = targets
                .into_iter()
                .filter_map(|t| synced.destinations.get(&t.name).map(|id| (*id, t)))
                .collect();
            pipes.push(PipeRuntime {
                config,
                feed_url,
                synced,
                targets: by_id,
            });
        }
        if deactivate_others {
            let keep: Vec<String> = pipes.iter().map(|p| p.config.name.clone()).collect();
            self.store
                .deactivate_pipes_except(self.ws, &keep)
                .await
                .map_err(|e| LoadErrors(vec![e.to_string()]))?;
        }
        self.pipes = pipes;
        self.adapters.lock().await.clear();
        Ok(())
    }

    async fn adapter(
        &self,
        destination_id: i64,
    ) -> Result<Option<(Arc<dyn Adapter>, ResolvedTarget)>> {
        let Some(target) = self
            .pipes
            .iter()
            .find_map(|p| p.targets.get(&destination_id))
        else {
            return Ok(None);
        };
        let mut cache = self.adapters.lock().await;
        if let Some(a) = cache.get(&destination_id) {
            return Ok(Some((a.clone(), target.clone())));
        }
        let a = self.factory.build(target)?;
        cache.insert(destination_id, a.clone());
        Ok(Some((a, target.clone())))
    }

    /// One pass: poll due feeds, recover interrupted sends, send what is due.
    /// Stops between steps when `shutdown` turns true; an in-flight request
    /// is always allowed to finish.
    pub async fn run_cycle(
        &self,
        opts: &RunOptions,
        shutdown: &watch::Receiver<bool>,
    ) -> Result<RunReport> {
        let mut report = RunReport::default();
        if let Some(name) = &opts.pipe
            && !self.pipes.iter().any(|p| &p.config.name == name)
        {
            return Err(CoreError::NotFound(format!(
                "no enabled pipe named `{name}`"
            )));
        }
        for p in &self.pipes {
            if *shutdown.borrow() {
                report.interrupted = true;
                return Ok(report);
            }
            if opts.pipe.as_ref().is_some_and(|n| n != &p.config.name) {
                continue;
            }
            let source = self.store.source(self.ws, p.synced.source_id).await?;
            if opts.force_poll || source.is_due(now()) {
                self.poll(p, &source, &mut report).await?;
            }
        }

        // Interrupted sends first: they are older than anything due now.
        loop {
            if *shutdown.borrow() {
                report.interrupted = true;
                return Ok(report);
            }
            let Some(id) = self
                .store
                .claim_expired(
                    self.ws,
                    &self.owner,
                    now(),
                    LEASE_SECS,
                    opts.pipe.as_deref(),
                )
                .await?
            else {
                break;
            };
            self.recover(id, &mut report).await?;
        }

        loop {
            if *shutdown.borrow() {
                report.interrupted = true;
                break;
            }
            let Some(id) = self
                .store
                .claim_due(
                    self.ws,
                    &self.owner,
                    now(),
                    LEASE_SECS,
                    opts.pipe.as_deref(),
                )
                .await?
            else {
                break;
            };
            self.process(id, &mut report).await?;
        }
        Ok(report)
    }

    /// Release leases this process still holds (only claims that never
    /// started sending). Call at shutdown.
    pub async fn release_leases(&self) -> Result<u64> {
        self.store.release_owned(self.ws, &self.owner, now()).await
    }

    /// When the next feed or delivery is due (Unix seconds).
    pub async fn next_wakeup(&self, pipe: Option<&str>) -> Result<Option<i64>> {
        let mut next: Option<i64> = None;
        let mut consider = |t: i64| next = Some(next.map_or(t, |n: i64| n.min(t)));
        for p in &self.pipes {
            if pipe.is_some_and(|n| n != p.config.name) {
                continue;
            }
            let s = self.store.source(self.ws, p.synced.source_id).await?;
            consider(s.next_check_at());
        }
        if let Some(t) = self.store.next_delivery_due(self.ws, pipe).await? {
            consider(t);
        }
        Ok(next)
    }

    async fn poll(
        &self,
        p: &PipeRuntime,
        source: &SourceRow,
        report: &mut RunReport,
    ) -> Result<()> {
        let name = &p.config.name;
        report.feeds_checked += 1;
        let fetched = feed::fetch(
            &self.feed_client,
            &p.feed_url,
            source.etag.as_deref(),
            source.last_modified.as_deref(),
        )
        .await;
        let ts = now();
        let (items, etag, last_modified, status) = match fetched {
            Err(e) => {
                let msg = e.to_string();
                tracing::warn!(pipe = %name, error = %msg, "feed failed");
                self.store
                    .record_check(self.ws, source.id, ts, status_of(&e), Some(&msg))
                    .await?;
                report.feed_errors.push(FeedFailure {
                    pipe: name.clone(),
                    error: msg,
                });
                return Ok(());
            }
            Ok(FetchResult::NotModified) => {
                self.store
                    .record_check(self.ws, source.id, ts, Some(304), None)
                    .await?;
                report.feeds_not_modified += 1;
                return Ok(());
            }
            Ok(FetchResult::Fetched {
                items,
                etag,
                last_modified,
                status,
            }) => (items, etag, last_modified, status),
        };

        if source.initialized_at.is_none() {
            // Safe start: everything already in the feed is marked seen.
            let mut marked = 0;
            for item in &items {
                let key = key_for(source.id, item);
                if self
                    .store
                    .insert_item(self.ws, source.id, &key, item, true, &[], ts)
                    .await?
                    .is_some()
                {
                    marked += 1;
                }
            }
            self.store.mark_initialized(self.ws, source.id, ts).await?;
            report.safe_starts.push(SafeStart {
                pipe: name.clone(),
                items_marked: marked,
            });
        } else {
            let initialized_at = source.initialized_at.unwrap_or(ts);
            for item in oldest_first(items) {
                let key = key_for(source.id, &item);
                let too_old = item
                    .published
                    .is_some_and(|p| p.timestamp() < initialized_at - AGE_GUARD_SECS);
                let deliveries = if too_old {
                    vec![]
                } else {
                    self.deliveries_for(p, &item)
                };
                if let Some(_id) = self
                    .store
                    .insert_item(self.ws, source.id, &key, &item, too_old, &deliveries, ts)
                    .await?
                    && !too_old
                {
                    report.new_items += 1;
                    report.deliveries_created += deliveries.len();
                }
            }
        }
        self.store
            .record_fetch(
                self.ws,
                source.id,
                ts,
                status,
                etag.as_deref(),
                last_modified.as_deref(),
            )
            .await?;
        Ok(())
    }

    fn deliveries_for(&self, p: &PipeRuntime, item: &FeedItem) -> Vec<NewDelivery> {
        let rejected = p.config.filters.reject_reason(&item.categories);
        let mut ids: Vec<i64> = p.targets.keys().copied().collect();
        ids.sort_unstable();
        ids.into_iter()
            .map(|destination_id| match &rejected {
                Some(reason) => NewDelivery {
                    destination_id,
                    state: DeliveryState::Skipped,
                    note: Some(reason.clone()),
                },
                None => NewDelivery {
                    destination_id,
                    state: if p.config.review {
                        DeliveryState::PendingReview
                    } else {
                        DeliveryState::Queued
                    },
                    note: None,
                },
            })
            .collect()
    }

    fn summary(job: &Job, detail: Option<String>, next: Option<i64>) -> SentSummary {
        SentSummary {
            delivery_id: job.delivery_id,
            pipe: job.pipe.clone(),
            destination: job.destination.clone(),
            platform: job.platform,
            title: job.item.title.clone(),
            detail,
            next_attempt_at: next,
        }
    }

    /// Send one claimed delivery.
    async fn process(&self, id: i64, report: &mut RunReport) -> Result<()> {
        let ws = self.ws;
        let owner = self.owner.as_str();
        let job = self.store.job(ws, id).await?;
        let ts = now();

        let Some((adapter, target)) = self.adapter(job.destination_id).await? else {
            // The destination left the config between claim and now.
            self.store
                .finish_retry(ws, id, owner, ts + 60, None, false, ts)
                .await?;
            return Ok(());
        };

        if let Some(until) = job.blocked_until.filter(|u| *u > ts) {
            self.store
                .finish_retry(ws, id, owner, until, None, false, ts)
                .await?;
            report.deferred += 1;
            return Ok(());
        }

        // Text: an approved edit, or the template fitted to the limit.
        let text = match &job.text_override {
            Some(t) => {
                let n = text::count(job.platform, t);
                let limit = job.platform.char_limit();
                if n > limit {
                    let msg = format!(
                        "edited text is {n} characters; the {} limit is {limit}",
                        job.platform.display_name()
                    );
                    return self.fail(&job, report, &msg, false).await;
                }
                t.clone()
            }
            None => match render_for(job.platform, &target.template, &job.item) {
                Ok(f) => f.text,
                Err(e) => return self.fail(&job, report, &e.to_string(), false).await,
            },
        };

        // Budgets. Never send into a known exhausted budget.
        let budget_since = ts;
        match job.platform {
            Platform::X => {
                let cap = target.x_monthly_cap_usd.unwrap_or(0.0);
                let cost = budget::x_cost(&text);
                let month = month_start(ts);
                if let Reservation::Exhausted { used, .. } = self
                    .store
                    .reserve_x_spend(ws, job.destination_id, id, cost, cap, month, ts)
                    .await?
                {
                    let reason = format!(
                        "X monthly cap of ${cap:.2} reached (${used:.2} spent this month; this post would cost ${cost:.3})"
                    );
                    self.store
                        .finish_terminal(ws, id, owner, DeliveryState::Skipped, &reason, false, ts)
                        .await?;
                    report.warn(format!(
                        "pipe `{}` destination `{}`: X monthly cap of ${cap:.2} reached; X posts are skipped until next month or a higher `x_monthly_cap_usd`",
                        job.pipe, job.destination
                    ));
                    report.skipped.push(Self::summary(&job, Some(reason), None));
                    return Ok(());
                }
            }
            Platform::Bluesky => {
                if let Reservation::Exhausted { until, used } = self
                    .store
                    .reserve_bsky_points(
                        ws,
                        job.destination_id,
                        &job.account,
                        id,
                        budget::BSKY_POINTS_PER_POST,
                        ts,
                    )
                    .await?
                {
                    let next = until.unwrap_or(ts + 600).max(ts + 1);
                    self.store
                        .finish_retry(ws, id, owner, next, None, false, ts)
                        .await?;
                    report.deferred += 1;
                    report.warn(format!(
                        "Bluesky account {}: write budget used up ({used:.0} points); waiting",
                        job.account
                    ));
                    return Ok(());
                }
            }
            Platform::Threads => match adapter.quota().await {
                Ok(Some(q)) if q.used >= q.total => {
                    let next = ts + THREADS_WAIT_SECS;
                    self.store
                        .finish_retry(ws, id, owner, next, None, false, ts)
                        .await?;
                    report.deferred += 1;
                    report.warn(format!(
                        "Threads account {}: publishing quota used up ({}/{} in 24 h); waiting",
                        job.account, q.used, q.total
                    ));
                    return Ok(());
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::debug!(error = %e, "threads quota check failed; trying the post anyway")
                }
            },
            _ => {}
        }

        let post = OutgoingPost {
            text: text.clone(),
            link: job.item.link.clone(),
            title: job.item.title.clone(),
            summary: job.item.summary.clone(),
            image_url: job.item.image_url.clone(),
            idempotency_key: job.idempotency_key.clone(),
        };
        if !self
            .store
            .mark_send_started(ws, id, owner, &text, ts)
            .await?
        {
            // Lost the lease (should not happen within LEASE_SECS).
            return Ok(());
        }
        let result = match tokio::time::timeout(SEND_TIMEOUT, adapter.post(&post)).await {
            Ok(r) => r,
            Err(_) => Err(SendError::Uncertain {
                message: "send timed out".into(),
            }),
        };
        let done = now();
        match result {
            Ok(posted) => {
                self.store
                    .finish_posted(
                        ws,
                        id,
                        owner,
                        &posted.remote_id,
                        posted.url.as_deref(),
                        true,
                        done,
                    )
                    .await?;
                self.store
                    .record_attempt(
                        ws,
                        id,
                        ts,
                        done,
                        Some(posted.http_status),
                        "posted",
                        None,
                        None,
                    )
                    .await?;
                report.posted.push(Self::summary(&job, posted.url, None));
            }
            Err(SendError::Uncertain { message }) => {
                let msg = format!(
                    "{message}; outcome unknown, will check {} before resending",
                    job.platform.display_name()
                );
                self.store
                    .finish_uncertain(ws, id, owner, &msg, done)
                    .await?;
                self.store
                    .record_attempt(ws, id, ts, done, None, "uncertain", Some(&msg), None)
                    .await?;
                report.warn(format!(
                    "delivery {id} ({} / {}): {msg}",
                    job.pipe, job.destination
                ));
            }
            Err(SendError::Permanent { status, message }) => {
                self.store.cancel_reservations(ws, id, budget_since).await?;
                let msg = describe(status, &message);
                self.store
                    .record_attempt(ws, id, ts, done, status, "failed", Some(&msg), None)
                    .await?;
                self.store
                    .finish_terminal(ws, id, owner, DeliveryState::Failed, &msg, true, done)
                    .await?;
                report.failed.push(Self::summary(&job, Some(msg), None));
            }
            Err(e @ (SendError::RateLimited { .. } | SendError::Transient { .. })) => {
                self.store.cancel_reservations(ws, id, budget_since).await?;
                let (status, retry_after) = match &e {
                    SendError::RateLimited {
                        status,
                        retry_after,
                        ..
                    } => (Some(*status), *retry_after),
                    SendError::Transient {
                        status,
                        retry_after,
                        ..
                    } => (*status, *retry_after),
                    _ => (None, None),
                };
                let msg = describe(status, e.message());
                let attempts = job.attempt_count + 1;
                match backoff::next(attempts, retry_after) {
                    Next::RetryIn(d) => {
                        let next = done + d.as_secs() as i64;
                        if matches!(e, SendError::RateLimited { .. }) {
                            self.store
                                .block_destination(ws, job.destination_id, next)
                                .await?;
                        }
                        self.store
                            .record_attempt(
                                ws,
                                id,
                                ts,
                                done,
                                status,
                                "retrying",
                                Some(&msg),
                                Some(next),
                            )
                            .await?;
                        self.store
                            .finish_retry(ws, id, owner, next, Some(&msg), true, done)
                            .await?;
                        report
                            .retrying
                            .push(Self::summary(&job, Some(msg), Some(next)));
                    }
                    Next::GiveUp => {
                        let msg = format!("{msg} (gave up after {attempts} attempts)");
                        self.store
                            .record_attempt(ws, id, ts, done, status, "failed", Some(&msg), None)
                            .await?;
                        self.store
                            .finish_terminal(ws, id, owner, DeliveryState::Failed, &msg, true, done)
                            .await?;
                        report.failed.push(Self::summary(&job, Some(msg), None));
                    }
                }
            }
        }
        Ok(())
    }

    async fn fail(&self, job: &Job, report: &mut RunReport, msg: &str, count: bool) -> Result<()> {
        let ts = now();
        self.store
            .record_attempt(
                self.ws,
                job.delivery_id,
                ts,
                ts,
                None,
                "failed",
                Some(msg),
                None,
            )
            .await?;
        self.store
            .finish_terminal(
                self.ws,
                job.delivery_id,
                &self.owner,
                DeliveryState::Failed,
                msg,
                count,
                ts,
            )
            .await?;
        report
            .failed
            .push(Self::summary(job, Some(msg.to_string()), None));
        Ok(())
    }

    /// A delivery found in `sending` with an expired lease.
    async fn recover(&self, id: i64, report: &mut RunReport) -> Result<()> {
        let ws = self.ws;
        let owner = self.owner.as_str();
        let job = self.store.job(ws, id).await?;
        let ts = now();
        if job.send_started_at.is_none() {
            // Claimed but never sent: safe to put back.
            self.store
                .finish_retry(ws, id, owner, ts, None, false, ts)
                .await?;
            return Ok(());
        }
        let Some((adapter, _)) = self.adapter(job.destination_id).await? else {
            return Ok(());
        };
        let link = job.item.link.clone().unwrap_or_default();
        let lookup = match adapter.find_existing(&link, &job.idempotency_key).await {
            Ok(l) => l,
            Err(e) => {
                // Leave it claimed; the lease expires and a later run checks again.
                tracing::warn!(delivery = id, error = %e, "could not check platform for an interrupted send");
                report.warn(format!(
                    "delivery {id}: could not check {} for an interrupted send ({e}); will check again",
                    job.platform.display_name()
                ));
                return Ok(());
            }
        };
        report.recovered += 1;
        let done = now();
        match lookup {
            Lookup::Found { remote_id, url } => {
                self.store
                    .record_attempt(
                        ws,
                        id,
                        ts,
                        done,
                        None,
                        "recovered",
                        Some("found on platform after interrupted send"),
                        None,
                    )
                    .await?;
                self.store
                    .finish_posted(ws, id, owner, &remote_id, url.as_deref(), false, done)
                    .await?;
                report.posted.push(Self::summary(
                    &job,
                    Some("found after an interrupted send".into()),
                    None,
                ));
            }
            Lookup::NotFound | Lookup::ResendSafe => {
                let next = match lookup {
                    Lookup::ResendSafe => done,
                    _ => match backoff::next(job.attempt_count, None) {
                        Next::RetryIn(d) => done + d.as_secs() as i64,
                        Next::GiveUp => done,
                    },
                };
                self.store
                    .record_attempt(
                        ws,
                        id,
                        ts,
                        done,
                        None,
                        "requeued",
                        Some("not found on platform after interrupted send"),
                        Some(next),
                    )
                    .await?;
                self.store
                    .finish_retry(ws, id, owner, next, None, false, done)
                    .await?;
            }
            Lookup::Unsupported => {
                let msg = format!(
                    "the send was interrupted and {} cannot be checked for the post, so it was not resent to avoid a duplicate; run `pregona retry {id}` if the post is missing",
                    job.platform.display_name()
                );
                self.store
                    .record_attempt(ws, id, ts, done, None, "failed", Some(&msg), None)
                    .await?;
                self.store
                    .finish_terminal(ws, id, owner, DeliveryState::Failed, &msg, false, done)
                    .await?;
                report.failed.push(Self::summary(&job, Some(msg), None));
            }
        }
        Ok(())
    }

    /// Check a target's credentials against the platform.
    pub async fn check_auth(
        factory: &dyn AdapterFactory,
        target: &ResolvedTarget,
    ) -> std::result::Result<String, String> {
        let a = factory.build(target).map_err(|e| e.to_string())?;
        a.check_auth().await.map_err(|e| e.to_string())
    }
}

fn status_of(e: &feed::FeedError) -> Option<u16> {
    match e {
        feed::FeedError::Status(s) => Some(*s),
        _ => None,
    }
}

fn describe(status: Option<u16>, message: &str) -> String {
    match status {
        Some(s) => format!("HTTP {s}: {message}"),
        None => message.to_string(),
    }
}

fn lease_owner_id() -> String {
    use rand::RngCore;
    let mut b = [0u8; 4];
    rand::thread_rng().fill_bytes(&mut b);
    format!(
        "pid{}-{}",
        std::process::id(),
        b.iter().map(|x| format!("{x:02x}")).collect::<String>()
    )
}

/// The dedupe key of a feed item in a source.
pub fn key_for(source_id: i64, item: &FeedItem) -> String {
    item_key(
        source_id,
        item.guid.as_deref(),
        item.link.as_deref(),
        &item.title,
        item.published,
    )
}

/// Items ordered oldest first, so posts go out in publication order.
fn oldest_first(mut items: Vec<FeedItem>) -> Vec<FeedItem> {
    if items.iter().all(|i| i.published.is_some()) {
        items.sort_by_key(|i| i.published);
    } else {
        // Feeds list newest first; without dates, reverse document order.
        items.reverse();
    }
    items
}

/// Items ordered newest first (for `preview --item <n>`).
pub fn newest_first(mut items: Vec<FeedItem>) -> Vec<FeedItem> {
    if items.iter().all(|i| i.published.is_some()) {
        items.sort_by_key(|i| std::cmp::Reverse(i.published));
    }
    items
}

pub fn context_for(item: &FeedItem) -> ItemContext {
    ItemContext::new(
        &item.title,
        item.link.as_deref(),
        &item.summary,
        item.author.as_deref(),
        &item.categories,
        item.published,
    )
}

/// The one function both `preview` and `run` use to produce post text.
pub fn render_for(platform: Platform, template: &str, item: &FeedItem) -> Result<Fitted> {
    text::fit(platform, template, &context_for(item))
}

// ---------------------------------------------------------------------------
// Preview and dry run (never write, never post)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct PreviewPost {
    pub destination: String,
    pub platform: Platform,
    pub text: Option<String>,
    pub count: Option<usize>,
    pub limit: usize,
    pub truncated: bool,
    pub x_cost_usd: Option<f64>,
    pub error: Option<String>,
    pub note: Option<String>,
}

pub fn preview_posts(
    pipe: &PipeConfig,
    targets: &[TargetConfig],
    item: &FeedItem,
) -> Vec<PreviewPost> {
    let filtered = pipe.filters.reject_reason(&item.categories);
    targets
        .iter()
        .map(|t| {
            let rendered = render_for(t.platform, &t.template, item);
            let (text, count, truncated, error) = match rendered {
                Ok(f) => (Some(f.text), Some(f.count), f.truncated, None),
                Err(e) => (None, None, false, Some(e.to_string())),
            };
            let x_cost_usd = match (t.platform, &text) {
                (Platform::X, Some(txt)) => Some(budget::x_cost(txt)),
                _ => None,
            };
            let mut notes = Vec::new();
            if let Some(f) = &filtered {
                notes.push(f.clone());
            }
            if pipe.review {
                notes.push("waits for `pregona review approve`".to_string());
            }
            PreviewPost {
                destination: t.name.clone(),
                platform: t.platform,
                text,
                count,
                limit: t.platform.char_limit(),
                truncated,
                x_cost_usd,
                error,
                note: if notes.is_empty() {
                    None
                } else {
                    Some(notes.join("; "))
                },
            }
        })
        .collect()
}

#[derive(Debug, Clone, Serialize)]
pub struct DryRunPipe {
    pub pipe: String,
    /// `first_run`, `not_modified`, `not_due`, `error` or `ok`
    pub status: String,
    pub detail: Option<String>,
    pub items: Vec<DryRunItem>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DryRunItem {
    pub title: String,
    pub link: Option<String>,
    pub posts: Vec<PreviewPost>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DryRunDue {
    pub delivery_id: i64,
    pub pipe: String,
    pub post: PreviewPost,
    pub title: String,
}

#[derive(Debug, Clone, Serialize, Default)]
pub struct DryRunReport {
    pub pipes: Vec<DryRunPipe>,
    pub due: Vec<DryRunDue>,
}

impl DryRunReport {
    pub fn exit_code(&self) -> i32 {
        if self.pipes.iter().any(|p| p.status == "error") {
            3
        } else {
            0
        }
    }
}

/// What `run --once` would do, without writing anything. `store` is a
/// read-only handle, or `None` if no state exists yet.
pub async fn dry_run(
    store: Option<&Store>,
    ws: WorkspaceId,
    files: &[PipeFile],
    pipe_filter: Option<&str>,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<DryRunReport> {
    let client = crate::http::client();
    let mut report = DryRunReport::default();
    let ts = now();
    for f in files.iter().filter(|f| f.pipe.enabled) {
        let p = &f.pipe;
        if pipe_filter.is_some_and(|n| n != p.name) {
            continue;
        }
        let mut out = DryRunPipe {
            pipe: p.name.clone(),
            status: "ok".into(),
            detail: None,
            items: vec![],
        };
        let feed_url = match resolve_feed_url(p, env) {
            Ok(u) => u,
            Err(e) => {
                out.status = "error".into();
                out.detail = Some(e.to_string());
                report.pipes.push(out);
                continue;
            }
        };
        let existing = match store {
            Some(s) => s.find_pipe(ws, &p.name, &feed_url).await?,
            None => None,
        };
        let source = existing.as_ref().and_then(|(_, s, _)| s.clone());
        if let Some(s) = &source
            && !s.is_due(ts)
        {
            out.status = "not_due".into();
            out.detail = Some(format!(
                "next check at {}",
                crate::time::rfc3339(s.next_check_at())
            ));
            report.pipes.push(out);
            continue;
        }
        let fetched = feed::fetch(
            &client,
            &feed_url,
            source.as_ref().and_then(|s| s.etag.as_deref()),
            source.as_ref().and_then(|s| s.last_modified.as_deref()),
        )
        .await;
        let items = match fetched {
            Err(e) => {
                out.status = "error".into();
                out.detail = Some(e.to_string());
                report.pipes.push(out);
                continue;
            }
            Ok(FetchResult::NotModified) => {
                out.status = "not_modified".into();
                report.pipes.push(out);
                continue;
            }
            Ok(FetchResult::Fetched { items, .. }) => items,
        };
        let initialized = source.as_ref().and_then(|s| s.initialized_at);
        match (source.as_ref(), initialized) {
            (Some(s), Some(init)) => {
                let store = store.ok_or_else(|| CoreError::Invalid("state missing".into()))?;
                for item in oldest_first(items) {
                    if store.item_exists(ws, s.id, &key_for(s.id, &item)).await? {
                        continue;
                    }
                    if item
                        .published
                        .is_some_and(|p| p.timestamp() < init - AGE_GUARD_SECS)
                    {
                        continue;
                    }
                    out.items.push(DryRunItem {
                        title: item.title.clone(),
                        link: item.link.clone(),
                        posts: preview_posts(p, &p.targets, &item),
                    });
                }
            }
            _ => {
                out.status = "first_run".into();
                out.detail = Some(format!(
                    "first run: would mark {} items as seen and post nothing",
                    items.len()
                ));
            }
        }
        report.pipes.push(out);
    }

    if let Some(store) = store {
        for id in store.due_deliveries(ws, ts, pipe_filter).await? {
            let job = store.job(ws, id).await?;
            let Some(pf) = files.iter().find(|f| f.pipe.name == job.pipe) else {
                continue;
            };
            let Some(t) = pf.pipe.targets.iter().find(|t| t.name == job.destination) else {
                continue;
            };
            let mut post = preview_posts(&pf.pipe, std::slice::from_ref(t), &job.item)
                .into_iter()
                .next()
                .ok_or_else(|| CoreError::Invalid("no preview".into()))?;
            post.note = None;
            if let Some(txt) = &job.text_override {
                post.count = Some(text::count(t.platform, txt));
                post.text = Some(txt.clone());
            }
            report.due.push(DryRunDue {
                delivery_id: id,
                pipe: job.pipe.clone(),
                title: job.item.title.clone(),
                post,
            });
        }
    }
    Ok(report)
}

// ---------------------------------------------------------------------------
// Status
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
pub struct PipeStatus {
    pub pipe: String,
    pub active: bool,
    pub review: bool,
    pub feed: String,
    pub every_secs: i64,
    pub initialized: bool,
    pub last_checked_at: Option<i64>,
    pub next_check_at: Option<i64>,
    pub last_error: Option<String>,
    pub counts: DeliveryCounts,
    pub destinations: Vec<DestinationStatus>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DestinationStatus {
    pub name: String,
    pub platform: Platform,
    pub account: String,
    pub blocked_until: Option<i64>,
    /// Human-readable budget line, e.g. `$3.40 of $25.00 this month`.
    pub budget: Option<String>,
    pub x_spent_usd: Option<f64>,
    pub x_cap_usd: Option<f64>,
    pub bsky_points_hour: Option<f64>,
    pub bsky_points_day: Option<f64>,
    pub threads_posts_24h: Option<i64>,
}

/// Status of every pipe in the config that has state.
pub async fn status(
    store: &Store,
    ws: WorkspaceId,
    files: &[PipeFile],
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Vec<PipeStatus>> {
    let ts = now();
    let mut out = Vec::new();
    for f in files {
        let p = &f.pipe;
        let feed_url = resolve_feed_url(p, env).unwrap_or_else(|_| p.source.feed.clone());
        let Some((pipe_id, source, _)) = store.find_pipe(ws, &p.name, &feed_url).await? else {
            out.push(PipeStatus {
                pipe: p.name.clone(),
                active: p.enabled,
                review: p.review,
                feed: crate::redact::url(&feed_url),
                every_secs: p.source.every.0.as_secs() as i64,
                initialized: false,
                last_checked_at: None,
                next_check_at: None,
                last_error: None,
                counts: DeliveryCounts::default(),
                destinations: vec![],
            });
            continue;
        };
        let counts = store.delivery_counts(ws, pipe_id, ts).await?;
        let dests: Vec<DestinationRow> = store.destinations(ws, pipe_id).await?;
        let mut dstatus = Vec::new();
        for d in dests.into_iter().filter(|d| d.active) {
            let mut s = DestinationStatus {
                name: d.name.clone(),
                platform: d.platform,
                account: d.account.clone(),
                blocked_until: d.blocked_until.filter(|b| *b > ts),
                budget: None,
                x_spent_usd: None,
                x_cap_usd: None,
                bsky_points_hour: None,
                bsky_points_day: None,
                threads_posts_24h: None,
            };
            match d.platform {
                Platform::X => {
                    let spent = store.x_spent(ws, d.id, month_start(ts)).await?;
                    let cap = p
                        .targets
                        .iter()
                        .find(|t| t.name == d.name)
                        .and_then(|t| t.x_monthly_cap_usd);
                    s.budget = Some(match cap {
                        Some(c) => format!("${spent:.2} of ${c:.2} this month"),
                        None => format!("${spent:.2} this month"),
                    });
                    s.x_spent_usd = Some(spent);
                    s.x_cap_usd = cap;
                }
                Platform::Bluesky => {
                    let h = store.bsky_points(ws, &d.account, ts - 3600).await?;
                    let day = store.bsky_points(ws, &d.account, ts - 86_400).await?;
                    s.budget = Some(format!(
                        "{h:.0}/{:.0} points this hour, {day:.0}/{:.0} today",
                        budget::BSKY_POINTS_PER_HOUR,
                        budget::BSKY_POINTS_PER_DAY
                    ));
                    s.bsky_points_hour = Some(h);
                    s.bsky_points_day = Some(day);
                }
                Platform::Threads => {
                    let n = store.threads_posts_24h(ws, &d.account, ts).await?;
                    s.budget = Some(format!(
                        "{n}/{} posts in 24 h",
                        budget::THREADS_POSTS_PER_DAY
                    ));
                    s.threads_posts_24h = Some(n);
                }
                _ => {}
            }
            dstatus.push(s);
        }
        out.push(PipeStatus {
            pipe: p.name.clone(),
            active: p.enabled,
            review: p.review,
            feed: crate::redact::url(&feed_url),
            every_secs: p.source.every.0.as_secs() as i64,
            initialized: source.as_ref().is_some_and(|s| s.initialized_at.is_some()),
            last_checked_at: source.as_ref().and_then(|s| s.last_checked_at),
            next_check_at: source.as_ref().map(SourceRow::next_check_at),
            last_error: source.as_ref().and_then(|s| s.last_error.clone()),
            counts,
            destinations: dstatus,
        });
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Backfill
// ---------------------------------------------------------------------------

/// Items `backfill` would post: the newest `n` that safe start marked seen.
pub async fn backfill_candidates(
    store: &Store,
    ws: WorkspaceId,
    pipe: &PipeRuntime,
    n: i64,
) -> Result<Vec<crate::store::ItemSummary>> {
    store
        .backfill_candidates(ws, pipe.synced.source_id, n)
        .await
}

/// Create deliveries for the given items to every destination of the pipe.
pub async fn backfill(
    store: &Store,
    ws: WorkspaceId,
    pipe: &PipeRuntime,
    item_ids: &[i64],
) -> Result<u64> {
    let state = if pipe.config.review {
        DeliveryState::PendingReview
    } else {
        DeliveryState::Queued
    };
    let mut ids: Vec<i64> = pipe.targets.keys().copied().collect();
    ids.sort_unstable();
    let deliveries: Vec<NewDelivery> = ids
        .into_iter()
        .map(|destination_id| NewDelivery {
            destination_id,
            state,
            note: None,
        })
        .collect();
    store
        .create_deliveries(ws, item_ids, &deliveries, now())
        .await
}

/// Distinct env var names referenced anywhere in a pipe.
pub fn env_refs(pipe: &PipeConfig) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut scan = |s: &str| {
        if let Err(names) = crate::config::interpolate(s, &|_| None) {
            out.extend(names);
        }
    };
    scan(&pipe.source.feed);
    for t in &pipe.targets {
        for v in t.fields.values() {
            scan(v);
        }
        if let Some(b) = &t.api_base {
            scan(b);
        }
    }
    out
}
