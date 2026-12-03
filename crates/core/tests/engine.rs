//! Engine behaviour with a fake adapter and a wiremock feed.

use async_trait::async_trait;
use pregona_core::Platform;
use pregona_core::adapter::{
    Adapter, AdapterFactory, Lookup, OutgoingPost, Posted, Quota, SendError,
};
use pregona_core::config::{CredentialSet, PipeFile, ResolvedTarget, parse_pipe};
use pregona_core::engine::{Engine, RunOptions, RunReport};
use pregona_core::store::{DEFAULT_WORKSPACE as WS, DeliveryState, LogFilter, Store};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Shared {
    sent: Vec<(String, String)>,
    responses: HashMap<String, VecDeque<Result<(), SendError>>>,
    quota: Option<Quota>,
    lookup: Option<Lookup>,
    delay: Option<Duration>,
}

#[derive(Clone, Default)]
struct Fake(Arc<Mutex<Shared>>);

impl Fake {
    fn sent(&self) -> Vec<(String, String)> {
        self.0.lock().unwrap().sent.clone()
    }
    fn script(&self, dest: &str, r: Vec<Result<(), SendError>>) {
        self.0
            .lock()
            .unwrap()
            .responses
            .insert(dest.into(), r.into());
    }
}

struct FakeAdapter {
    name: String,
    platform: Platform,
    shared: Fake,
}

#[async_trait]
impl Adapter for FakeAdapter {
    fn platform(&self) -> Platform {
        self.platform
    }
    async fn check_auth(&self) -> Result<String, SendError> {
        Ok("fake".into())
    }
    async fn post(&self, post: &OutgoingPost) -> Result<Posted, SendError> {
        let delay = self.shared.0.lock().unwrap().delay;
        if let Some(d) = delay {
            tokio::time::sleep(d).await;
        }
        let mut s = self.shared.0.lock().unwrap();
        let next = s
            .responses
            .get_mut(&self.name)
            .and_then(|q| q.pop_front())
            .unwrap_or(Ok(()));
        next?;
        s.sent.push((self.name.clone(), post.text.clone()));
        let n = s.sent.len();
        Ok(Posted {
            remote_id: format!("r{n}"),
            url: None,
            http_status: 200,
        })
    }
    async fn find_existing(&self, _link: &str, _key: &str) -> Result<Lookup, SendError> {
        Ok(self
            .shared
            .0
            .lock()
            .unwrap()
            .lookup
            .clone()
            .unwrap_or(Lookup::NotFound))
    }
    async fn quota(&self) -> Result<Option<Quota>, SendError> {
        Ok(self.shared.0.lock().unwrap().quota)
    }
}

impl AdapterFactory for Fake {
    fn build(&self, t: &ResolvedTarget) -> pregona_core::Result<Arc<dyn Adapter>> {
        Ok(Arc::new(FakeAdapter {
            name: t.name.clone(),
            platform: t.platform,
            shared: self.clone(),
        }))
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Items are dated relative to now: the engine ignores items published more
/// than `AGE_GUARD_SECS` before a pipe's first run, so fixed dates go stale.
fn rss(items: &[(&str, &str)]) -> String {
    let base = chrono::Utc::now() - chrono::Duration::hours(2);
    let mut s =
        String::from(r#"<?xml version="1.0"?><rss version="2.0"><channel><title>T</title>"#);
    for (i, (guid, title)) in items.iter().enumerate() {
        let published = base + chrono::Duration::minutes(59 - i as i64);
        s.push_str(&format!(
            "<item><title>{title}</title><link>https://news.example/{guid}</link><guid>{guid}</guid>\
             <pubDate>{}</pubDate></item>",
            published.to_rfc2822()
        ));
    }
    s.push_str("</channel></rss>");
    s
}

async fn feed_server(body: String) -> MockServer {
    let server = MockServer::start().await;
    set_feed(&server, body).await;
    server
}

async fn set_feed(server: &MockServer, body: String) {
    server.reset().await;
    let etag = format!("\"{}\"", body.len());
    Mock::given(method("GET"))
        .and(path("/feed.xml"))
        .and(header("if-none-match", etag.as_str()))
        .respond_with(ResponseTemplate::new(304))
        .with_priority(1)
        .mount(server)
        .await;
    Mock::given(method("GET"))
        .and(path("/feed.xml"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("etag", etag.as_str())
                .insert_header("content-type", "application/rss+xml")
                .set_body_string(body),
        )
        .with_priority(5)
        .mount(server)
        .await;
}

fn pipe(feed: &str, extra: &str, targets: &str) -> Vec<PipeFile> {
    let yaml =
        format!("name: news\nsource: {{ feed: {feed}, every: 1m }}\n{extra}targets:\n{targets}");
    let p = parse_pipe(Path::new("news.yaml"), &yaml).unwrap_or_else(|e| panic!("{e}"));
    vec![PipeFile {
        path: PathBuf::from("news.yaml"),
        pipe: p,
    }]
}

const DISCORD: &str = "  - to: discord\n    webhook: https://discord.example/api/webhooks/1/t\n";

async fn engine(db: &Path, files: &[PipeFile], fake: &Fake) -> Engine {
    let store = Store::open(db).await.unwrap();
    let mut e = Engine::new(store, WS, Arc::new(fake.clone()));
    e.load(files, &|_| None, &CredentialSet::new())
        .await
        .unwrap();
    e
}

async fn cycle(e: &Engine) -> RunReport {
    let (_tx, rx) = watch::channel(false);
    e.run_cycle(
        &RunOptions {
            pipe: None,
            force_poll: true,
        },
        &rx,
    )
    .await
    .unwrap()
}

async fn deliveries(store: &Store) -> Vec<pregona_core::store::DeliveryRow> {
    store
        .log(
            WS,
            &LogFilter {
                limit: 1000,
                ..Default::default()
            },
        )
        .await
        .unwrap()
}

/// Make every retrying delivery due now.
async fn make_due(store: &Store) {
    for d in deliveries(store).await {
        store
            .set_delivery_times(WS, d.id, Some(0), None)
            .await
            .unwrap();
    }
    sqlx::query("UPDATE destinations SET blocked_until = NULL")
        .execute(store.pool())
        .await
        .unwrap();
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn safe_start_posts_nothing_then_new_items_post_once() {
    let dir = tempfile::tempdir().unwrap();
    let server = feed_server(rss(&[("a", "A"), ("b", "B")])).await;
    let fake = Fake::default();
    let files = pipe(&format!("{}/feed.xml", server.uri()), "", DISCORD);
    let e = engine(&dir.path().join("s.db"), &files, &fake).await;

    let r = cycle(&e).await;
    assert_eq!(r.safe_starts.len(), 1);
    assert_eq!(r.safe_starts[0].items_marked, 2);
    assert!(fake.sent().is_empty(), "first run must post nothing");
    assert!(deliveries(e.store()).await.is_empty());

    // Unchanged feed: 304, zero new items.
    let r = cycle(&e).await;
    assert_eq!(r.feeds_not_modified, 1);
    assert_eq!(r.new_items, 0);

    // A new item appears: posted exactly once.
    set_feed(&server, rss(&[("c", "C"), ("a", "A"), ("b", "B")])).await;
    let r = cycle(&e).await;
    assert_eq!(r.new_items, 1);
    assert_eq!(r.posted.len(), 1);
    assert_eq!(
        fake.sent(),
        vec![("discord".into(), "C\nhttps://news.example/c".into())]
    );

    // Same feed again (the server ignores the ETag this time): still nothing new.
    server.reset().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string(rss(&[
            ("c", "C"),
            ("a", "A"),
            ("b", "B"),
        ])))
        .mount(&server)
        .await;
    let r = cycle(&e).await;
    assert_eq!(r.new_items, 0);
    assert_eq!(fake.sent().len(), 1);
}

#[tokio::test]
async fn unchanged_feed_without_validators_creates_zero_items() {
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_string(rss(&[("a", "A")])))
        .mount(&server)
        .await;
    let fake = Fake::default();
    let e = engine(
        &dir.path().join("s.db"),
        &pipe(&format!("{}/feed.xml", server.uri()), "", DISCORD),
        &fake,
    )
    .await;
    cycle(&e).await;
    let r = cycle(&e).await;
    assert_eq!(r.new_items, 0);
    assert_eq!(
        e.store()
            .items_of_source(WS, e.pipes()[0].synced.source_id)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn feed_error_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    let fake = Fake::default();
    let e = engine(
        &dir.path().join("s.db"),
        &pipe(&format!("{}/feed.xml", server.uri()), "", DISCORD),
        &fake,
    )
    .await;
    let r = cycle(&e).await;
    assert_eq!(r.feed_errors.len(), 1);
    assert_eq!(r.exit_code(), 3);
}

async fn started_with_new_item(
    extra: &str,
    targets: &str,
    fake: &Fake,
    dir: &Path,
) -> (MockServer, Engine) {
    let server = feed_server(rss(&[("a", "A")])).await;
    let e = engine(
        &dir.join("s.db"),
        &pipe(&format!("{}/feed.xml", server.uri()), extra, targets),
        fake,
    )
    .await;
    cycle(&e).await;
    set_feed(&server, rss(&[("n", "New story"), ("a", "A")])).await;
    (server, e)
}

#[tokio::test]
async fn backoff_then_failed_with_exit_code_2() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let transient = || {
        Err(SendError::Transient {
            status: Some(500),
            retry_after: None,
            message: "boom".into(),
        })
    };
    fake.script("discord", (0..6).map(|_| transient()).collect());
    let (_s, e) = started_with_new_item("", DISCORD, &fake, dir.path()).await;

    let r = cycle(&e).await;
    assert_eq!(r.retrying.len(), 1);
    let first = &deliveries(e.store()).await[0];
    assert_eq!(first.state, "retrying");
    let wait = first.next_attempt_at.unwrap() - pregona_core::time::now();
    assert!(
        (28..=31).contains(&wait),
        "first retry after 30 s, got {wait}"
    );
    assert_eq!(r.exit_code(), 0, "pending retries are OK");

    // Not due yet: run --once leaves it alone.
    let r = cycle(&e).await;
    assert!(r.retrying.is_empty() && r.failed.is_empty());

    for _ in 0..4 {
        make_due(e.store()).await;
        let r = cycle(&e).await;
        assert_eq!(r.retrying.len(), 1);
    }
    make_due(e.store()).await;
    let r = cycle(&e).await;
    assert_eq!(r.failed.len(), 1);
    assert_eq!(r.exit_code(), 2);
    let d = &deliveries(e.store()).await[0];
    assert_eq!(d.state, "failed");
    assert_eq!(d.attempts.len(), 6);
    let delays: Vec<i64> = d
        .attempts
        .iter()
        .filter_map(|a| a.next_retry_at.map(|n| n - a.finished_at.unwrap()))
        .collect();
    assert_eq!(delays, vec![30, 120, 600, 3600, 21_600]);
}

#[tokio::test]
async fn retry_after_overrides_and_blocks_destination() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.script(
        "discord",
        vec![Err(SendError::RateLimited {
            status: 429,
            retry_after: Some(Duration::from_secs(900)),
            message: "slow".into(),
        })],
    );
    let (_s, e) = started_with_new_item("", DISCORD, &fake, dir.path()).await;
    let r = cycle(&e).await;
    assert_eq!(r.retrying.len(), 1);
    let d = &deliveries(e.store()).await[0];
    let wait = d.next_attempt_at.unwrap() - pregona_core::time::now();
    assert!((898..=901).contains(&wait), "{wait}");
    let dest = &e
        .store()
        .destinations(WS, e.pipes()[0].synced.pipe_id)
        .await
        .unwrap()[0];
    assert!(dest.blocked_until.unwrap() >= d.next_attempt_at.unwrap());

    // Even if the delivery is forced due, the destination block holds it back.
    e.store()
        .set_delivery_times(WS, d.id, Some(0), None)
        .await
        .unwrap();
    let r = cycle(&e).await;
    assert_eq!(r.deferred, 1);
    assert!(fake.sent().is_empty());
}

#[tokio::test]
async fn permanent_error_fails_immediately() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.script(
        "discord",
        vec![Err(SendError::Permanent {
            status: Some(401),
            message: "bad token".into(),
        })],
    );
    let (_s, e) = started_with_new_item("", DISCORD, &fake, dir.path()).await;
    let r = cycle(&e).await;
    assert_eq!(r.failed.len(), 1);
    assert_eq!(r.exit_code(), 2);
    // retry requeues it.
    let id = deliveries(e.store()).await[0].id;
    e.store()
        .retry_delivery(WS, id, pregona_core::time::now())
        .await
        .unwrap();
    let r = cycle(&e).await;
    assert_eq!(r.posted.len(), 1);
}

#[tokio::test]
async fn review_mode_waits_for_approval_with_edit() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let (_s, e) = started_with_new_item("review: true\n", DISCORD, &fake, dir.path()).await;
    cycle(&e).await;
    assert!(fake.sent().is_empty());
    let list = e.store().review_list(WS, None).await.unwrap();
    assert_eq!(list.len(), 1);
    let mut edits = HashMap::new();
    edits.insert("discord".to_string(), "Edited text".to_string());
    e.store()
        .review_approve(WS, list[0].item_id, &edits, pregona_core::time::now())
        .await
        .unwrap();
    cycle(&e).await;
    assert_eq!(fake.sent(), vec![("discord".into(), "Edited text".into())]);
}

#[tokio::test]
async fn filters_skip_items() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let server = feed_server(rss(&[("a", "A")])).await;
    let e = engine(
        &dir.path().join("s.db"),
        &pipe(
            &format!("{}/feed.xml", server.uri()),
            "filters: { exclude_categories: [sponsored] }\n",
            DISCORD,
        ),
        &fake,
    )
    .await;
    cycle(&e).await;
    set_feed(
        &server,
        rss(&[("n", "N")]).replace(
            "<guid>n</guid>",
            "<guid>n</guid><category>Sponsored</category>",
        ),
    )
    .await;
    cycle(&e).await;
    assert!(fake.sent().is_empty());
    assert_eq!(deliveries(e.store()).await[0].state, "skipped");
}

const X: &str = "  - to: x\n    consumer_key: k\n    consumer_secret: s\n    access_token: t\n    access_secret: a\n    x_monthly_cap_usd: 0.25\n";

#[tokio::test]
async fn x_stops_at_cap_with_single_warning() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let server = feed_server(rss(&[("a", "A")])).await;
    let e = engine(
        &dir.path().join("s.db"),
        &pipe(&format!("{}/feed.xml", server.uri()), "", X),
        &fake,
    )
    .await;
    cycle(&e).await;
    // Three new items with links: $0.20 each, cap $0.25 → one posts, two are skipped.
    set_feed(
        &server,
        rss(&[("n3", "N3"), ("n2", "N2"), ("n1", "N1"), ("a", "A")]),
    )
    .await;
    let r = cycle(&e).await;
    assert_eq!(r.posted.len(), 1);
    assert_eq!(r.skipped.len(), 2);
    assert_eq!(
        r.warnings
            .iter()
            .filter(|w| w.contains("X monthly cap"))
            .count(),
        1,
        "{:?}",
        r.warnings
    );
    assert_eq!(fake.sent().len(), 1);
    let skipped: Vec<_> = deliveries(e.store())
        .await
        .into_iter()
        .filter(|d| d.state == "skipped")
        .collect();
    assert!(
        skipped[0]
            .last_error
            .as_deref()
            .unwrap()
            .contains("cap of $0.25")
    );
    let spent = e
        .store()
        .x_spent(WS, *e.pipes()[0].targets.keys().next().unwrap(), 0)
        .await
        .unwrap();
    assert!((spent - 0.20).abs() < 1e-9);
}

const THREADS: &str = "  - to: threads\n    user_id: 77\n    access_token: t\n";

#[tokio::test]
async fn threads_waits_when_quota_is_used_up() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.0.lock().unwrap().quota = Some(Quota {
        used: 250,
        total: 250,
        window: Duration::from_secs(86_400),
    });
    let (_s, e) = started_with_new_item("", THREADS, &fake, dir.path()).await;
    let r = cycle(&e).await;
    assert_eq!(r.deferred, 1);
    assert!(r.failed.is_empty());
    assert_eq!(r.exit_code(), 0);
    assert_eq!(r.warnings.len(), 1);
    let d = &deliveries(e.store()).await[0];
    assert_eq!(d.state, "queued", "a quota wait is not an attempt");
    assert_eq!(d.attempt_count, 0);
    assert!(fake.sent().is_empty());

    fake.0.lock().unwrap().quota = Some(Quota {
        used: 10,
        total: 250,
        window: Duration::from_secs(86_400),
    });
    make_due(e.store()).await;
    let r = cycle(&e).await;
    assert_eq!(r.posted.len(), 1);
}

#[tokio::test]
async fn two_engines_never_double_post() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("s.db");
    let fake = Fake::default();
    fake.0.lock().unwrap().delay = Some(Duration::from_millis(20));
    let server = feed_server(rss(&[("a", "A")])).await;
    let files = pipe(&format!("{}/feed.xml", server.uri()), "", DISCORD);
    let e1 = engine(&db, &files, &fake).await;
    cycle(&e1).await;
    let items: Vec<(String, String)> = (0..12)
        .map(|i| (format!("n{i}"), format!("N{i}")))
        .collect();
    let refs: Vec<(&str, &str)> = items
        .iter()
        .map(|(a, b)| (a.as_str(), b.as_str()))
        .collect();
    set_feed(&server, rss(&refs)).await;
    let e2 = engine(&db, &files, &fake).await;
    let (r1, r2) = tokio::join!(cycle(&e1), cycle(&e2));
    assert_eq!(r1.posted.len() + r2.posted.len(), 12);
    let sent = fake.sent();
    let mut texts: Vec<_> = sent.iter().map(|(_, t)| t.clone()).collect();
    texts.sort();
    texts.dedup();
    assert_eq!(texts.len(), sent.len(), "no text posted twice");
    assert_eq!(sent.len(), 12);
}

#[tokio::test]
async fn interrupted_send_is_checked_before_resending() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.script(
        "discord",
        vec![Err(SendError::Uncertain {
            message: "read timeout".into(),
        })],
    );
    fake.0.lock().unwrap().lookup = Some(Lookup::Unsupported);
    let (_s, e) = started_with_new_item("", DISCORD, &fake, dir.path()).await;
    let r = cycle(&e).await;
    assert_eq!(r.warnings.len(), 1);
    assert_eq!(deliveries(e.store()).await[0].state, "sending");
    // Discord cannot be checked: fail rather than risk a duplicate.
    let r = cycle(&e).await;
    assert_eq!(r.failed.len(), 1);
    assert!(fake.sent().is_empty());
}

#[tokio::test]
async fn interrupted_send_found_on_platform_is_posted() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    fake.script(
        "bluesky",
        vec![Err(SendError::Uncertain {
            message: "read timeout".into(),
        })],
    );
    fake.0.lock().unwrap().lookup = Some(Lookup::Found {
        remote_id: "at://x".into(),
        url: None,
    });
    let targets = "  - to: bluesky\n    handle: h.example\n    password: p\n";
    let (_s, e) = started_with_new_item("", targets, &fake, dir.path()).await;
    cycle(&e).await;
    let r = cycle(&e).await;
    assert_eq!(r.recovered, 1);
    let d = &deliveries(e.store()).await[0];
    assert_eq!(d.state, "posted");
    assert!(fake.sent().is_empty(), "found, so not resent");
}

#[tokio::test]
async fn shutdown_releases_unstarted_claims() {
    let dir = tempfile::tempdir().unwrap();
    let fake = Fake::default();
    let (_s, e) = started_with_new_item("", DISCORD, &fake, dir.path()).await;
    let (tx, rx) = watch::channel(false);
    // Claim directly as if a send loop was about to start, then shut down.
    let now = pregona_core::time::now();
    let opts = RunOptions {
        pipe: None,
        force_poll: true,
    };
    // Poll to create the delivery, but stop before sending.
    tx.send(false).unwrap();
    let _ = e.run_cycle(&opts, &rx).await.unwrap();
    // It was posted in that cycle; create another and claim it manually.
    let id = deliveries(e.store()).await[0].id;
    sqlx::query("UPDATE deliveries SET state = 'queued', attempt_count = 0 WHERE id = ?")
        .bind(id)
        .execute(e.store().pool())
        .await
        .unwrap();
    let claimed = e
        .store()
        .claim_due(WS, e.owner(), now, 60, None)
        .await
        .unwrap();
    assert_eq!(claimed, Some(id));
    assert_eq!(e.release_leases().await.unwrap(), 1);
    let d = &deliveries(e.store()).await[0];
    assert_eq!(d.state, "queued");
    let _ = DeliveryState::Queued;
}
