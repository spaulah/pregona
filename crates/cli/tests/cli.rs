//! End-to-end tests of the `pregona` binary against wiremock.

use assert_cmd::Command as AssertCommand;
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn bin() -> PathBuf {
    assert_cmd::cargo::cargo_bin("pregona")
}

struct Env {
    dir: tempfile::TempDir,
}

impl Env {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("pipes")).unwrap();
        Env { dir }
    }
    fn root(&self) -> &Path {
        self.dir.path()
    }
    fn write_pipe(&self, name: &str, yaml: &str) {
        std::fs::write(self.root().join("pipes").join(format!("{name}.yaml")), yaml).unwrap();
    }
    fn cmd(&self) -> AssertCommand {
        let mut c = AssertCommand::new(bin());
        c.current_dir(self.root())
            .env_remove("PREGONA_DB")
            .env_remove("PREGONA_KEY")
            .env("NO_COLOR", "1");
        c
    }
    fn std_cmd(&self, args: &[&str]) -> Command {
        let mut c = Command::new(bin());
        c.current_dir(self.root())
            .args(args)
            .env_remove("PREGONA_DB")
            .env("NO_COLOR", "1")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        c
    }
    fn json(&self, args: &[&str]) -> Value {
        let out = self.cmd().args(args).arg("--json").output().unwrap();
        assert!(
            out.status.success(),
            "{:?}: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
        serde_json::from_slice(&out.stdout).unwrap()
    }
}

/// Items are dated relative to now: the engine ignores items published more
/// than a day before a pipe's first run, so fixed dates go stale.
fn rss(ids: &[usize]) -> String {
    let base = chrono::Utc::now() - chrono::Duration::hours(2);
    let mut s =
        String::from(r#"<?xml version="1.0"?><rss version="2.0"><channel><title>T</title>"#);
    for i in ids {
        let published = base + chrono::Duration::minutes((i % 60) as i64);
        s.push_str(&format!(
            "<item><title>Story {i}</title><link>https://news.example/{i}</link><guid>g{i}</guid>\
             <pubDate>{}</pubDate></item>",
            published.to_rfc2822()
        ));
    }
    s + "</channel></rss>"
}

async fn serve_feed(server: &MockServer, body: String) {
    Mock::given(method("GET"))
        .and(path("/feed.xml"))
        .respond_with(ResponseTemplate::new(200).set_body_string(body))
        .mount(server)
        .await;
}

async fn serve_discord(server: &MockServer, delay: Duration) {
    Mock::given(method("POST"))
        .and(path("/api/webhooks/1/tok"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(serde_json::json!({"id": "1", "channel_id": "2"}))
                .set_delay(delay),
        )
        .mount(server)
        .await;
}

fn discord_pipe(server: &MockServer, extra: &str) -> String {
    format!(
        "name: news\nsource: {{ feed: {0}/feed.xml, every: 1m }}\n{extra}targets:\n  - to: discord\n    webhook: {0}/api/webhooks/1/tok\n",
        server.uri()
    )
}

async fn discord_posts(server: &MockServer) -> Vec<String> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path().contains("webhooks"))
        .map(|r| {
            serde_json::from_slice::<Value>(&r.body).unwrap()["content"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect()
}

// ---------------------------------------------------------------------------

#[test]
fn check_reports_location_of_bad_field_and_missing_env() {
    let env = Env::new();
    env.write_pipe(
        "news",
        "name: news\nsource: { feed: https://news.example/feed.xml }\ntargets:\n  - to: telegram\n    bot_token: ${PREGONA_TEST_TG_TOKEN}\n    chat: \"@c\"\n    colour: blue\n",
    );
    let out = env.cmd().arg("check").output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stderr =
        String::from_utf8_lossy(&out.stdout).to_string() + &String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("news.yaml:7:5: targets[0]: unknown field `colour`"),
        "{stderr}"
    );

    env.write_pipe(
        "news",
        "name: news\nsource: { feed: https://news.example/feed.xml }\ntargets:\n  - to: telegram\n    bot_token: ${PREGONA_TEST_TG_TOKEN}\n    chat: \"@c\"\n",
    );
    let out = env.cmd().args(["check", "--no-auth"]).output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("missing environment variable PREGONA_TEST_TG_TOKEN"),
        "{stdout}"
    );

    let out = env
        .cmd()
        .args(["check", "--no-auth"])
        .env("PREGONA_TEST_TG_TOKEN", "1:abc")
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
}

#[test]
fn init_never_overwrites() {
    let env = Env::new();
    std::fs::write(env.root().join("pipes/example.yaml"), "mine").unwrap();
    env.cmd().arg("init").assert().success();
    assert_eq!(
        std::fs::read_to_string(env.root().join("pipes/example.yaml")).unwrap(),
        "mine"
    );
    assert!(env.root().join(".pregona/state.db").exists());
}

#[test]
fn usage_error_exits_1() {
    Env::new()
        .cmd()
        .args(["log", "--limit", "abc"])
        .assert()
        .code(1);
}

#[tokio::test(flavor = "multi_thread")]
async fn first_run_posts_nothing_and_unchanged_feed_adds_nothing() {
    let env = Env::new();
    let server = MockServer::start().await;
    serve_feed(&server, rss(&[1, 2, 3])).await;
    serve_discord(&server, Duration::ZERO).await;
    env.write_pipe("news", &discord_pipe(&server, ""));

    // Dry run before anything exists writes nothing.
    let out = env
        .cmd()
        .args(["run", "--once", "--dry-run"])
        .output()
        .unwrap();
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("would mark 3 items as seen"));
    assert!(
        !env.root().join(".pregona/state.db").exists(),
        "dry run must not create state"
    );

    let out = env.cmd().args(["run", "--once"]).output().unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        stdout.contains("first run, marked 3 item(s) as seen and posted nothing"),
        "{stdout}"
    );
    assert!(discord_posts(&server).await.is_empty());

    let r = env.json(&["run", "--once", "--force"]);
    assert_eq!(r["report"]["new_items"], 0);
    assert!(discord_posts(&server).await.is_empty());

    // Backfill posts deliberately.
    let out = env
        .cmd()
        .args(["backfill", "news", "--last", "1", "--yes"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        discord_posts(&server).await,
        vec!["Story 3\nhttps://news.example/3"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn exit_code_3_on_feed_error_and_2_on_failed_delivery() {
    let env = Env::new();
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/feed.xml"))
        .respond_with(ResponseTemplate::new(500))
        .mount(&server)
        .await;
    env.write_pipe("news", &discord_pipe(&server, ""));
    env.cmd().args(["run", "--once"]).assert().code(3);

    server.reset().await;
    serve_feed(&server, rss(&[1])).await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(401)
                .set_body_json(serde_json::json!({"message": "Invalid Webhook Token"})),
        )
        .mount(&server)
        .await;
    env.cmd()
        .args(["run", "--once", "--force"])
        .assert()
        .code(0);
    server.reset().await;
    serve_feed(&server, rss(&[1, 2])).await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(401)
                .set_body_json(serde_json::json!({"message": "Invalid Webhook Token"})),
        )
        .mount(&server)
        .await;
    let out = env
        .cmd()
        .args(["run", "--once", "--force"])
        .output()
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(2),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("Invalid Webhook Token"));
    assert!(
        !stdout.contains("/tok"),
        "webhook token must not be printed"
    );

    let log = env.json(&["log", "--state", "failed"]);
    assert_eq!(log.as_array().unwrap().len(), 1);
    assert_eq!(log[0]["attempts"][0]["http_status"], 401);
    let id = log[0]["id"].as_i64().unwrap().to_string();
    env.cmd().args(["retry", &id]).assert().success();
    assert_eq!(
        env.json(&["log", "--state", "queued"])
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn two_concurrent_runs_never_double_post() {
    let env = Env::new();
    let server = MockServer::start().await;
    serve_feed(&server, rss(&[0])).await;
    serve_discord(&server, Duration::from_millis(30)).await;
    env.write_pipe("news", &discord_pipe(&server, ""));
    env.cmd().args(["run", "--once"]).assert().success();

    let ids: Vec<usize> = (1..=20).collect();
    server.reset().await;
    serve_feed(&server, rss(&ids)).await;
    serve_discord(&server, Duration::from_millis(30)).await;

    let a = env.std_cmd(&["run", "--once", "--force"]).spawn().unwrap();
    let b = env.std_cmd(&["run", "--once", "--force"]).spawn().unwrap();
    let (ra, rb) = tokio::task::spawn_blocking(move || {
        (a.wait_with_output().unwrap(), b.wait_with_output().unwrap())
    })
    .await
    .unwrap();
    assert!(
        ra.status.success(),
        "{}",
        String::from_utf8_lossy(&ra.stderr)
    );
    assert!(
        rb.status.success(),
        "{}",
        String::from_utf8_lossy(&rb.stderr)
    );

    let posts = discord_posts(&server).await;
    let mut unique = posts.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(posts.len(), 20, "every new item posted exactly once");
    assert_eq!(unique.len(), 20, "no double posts");
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn sigterm_during_watch_leaves_nothing_in_sending() {
    let env = Env::new();
    let server = MockServer::start().await;
    serve_feed(&server, rss(&[1])).await;
    env.write_pipe("news", &discord_pipe(&server, "review: true\n"));
    env.cmd().args(["run", "--once"]).assert().success();
    server.reset().await;
    serve_feed(&server, rss(&[1, 2])).await;
    serve_discord(&server, Duration::from_secs(2)).await;
    env.cmd()
        .args(["run", "--once", "--force"])
        .assert()
        .success();
    let review = env.json(&["review", "list"]);
    let item = review[0]["item_id"].as_i64().unwrap().to_string();
    env.cmd()
        .args(["review", "approve", &item])
        .assert()
        .success();

    let child = env.std_cmd(&["watch"]).spawn().unwrap();
    let pid = child.id();
    // Wait until the send is in flight (the mock holds it for 2 s).
    let started = Instant::now();
    while server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .all(|r| !r.url.path().contains("webhooks"))
    {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "watch never sent"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let st = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .status()
        .unwrap();
    assert!(st.success());
    let out = tokio::task::spawn_blocking(move || child.wait_with_output().unwrap())
        .await
        .unwrap();
    assert_eq!(
        out.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stderr).contains("stopped"));

    assert!(
        env.json(&["log", "--state", "sending"])
            .as_array()
            .unwrap()
            .is_empty(),
        "nothing stuck in sending"
    );
    assert_eq!(
        env.json(&["log", "--state", "posted"])
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn status_and_backup() {
    let env = Env::new();
    let server = MockServer::start().await;
    serve_feed(&server, rss(&[1])).await;
    env.write_pipe("news", &discord_pipe(&server, ""));
    env.cmd().args(["run", "--once"]).assert().success();
    let st = env.json(&["status"]);
    assert_eq!(st[0]["pipe"], "news");
    assert_eq!(st[0]["initialized"], true);
    env.cmd().args(["backup", "snap.db"]).assert().success();
    assert!(env.root().join("snap.db").exists());
    env.cmd().args(["backup", "snap.db"]).assert().code(1);
}

#[test]
fn auth_requires_key_and_lists_names_only() {
    let env = Env::new();
    env.cmd().arg("init").assert().success();
    let out = env
        .cmd()
        .args(["auth", "add", "mastodon"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("PREGONA_KEY is not set"));
    let list = env.json(&["auth", "list"]);
    assert!(list.as_array().unwrap().is_empty());
}
