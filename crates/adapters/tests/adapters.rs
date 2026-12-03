//! Adapter tests against wiremock. No real network, no real credentials.

use pregona_adapters::bluesky::Bluesky;
use pregona_adapters::discord::Discord;
use pregona_adapters::mastodon::Mastodon;
use pregona_adapters::telegram::Telegram;
use pregona_adapters::threads::Threads;
use pregona_adapters::x::{Keys, X};
use pregona_core::adapter::{Adapter, Lookup, OutgoingPost, SendError};
use serde_json::{Value, json};
use std::time::Duration;
use wiremock::matchers::{body_string_contains, header, header_exists, method, path, path_regex};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

fn client() -> reqwest::Client {
    pregona_core::http::client()
}

fn post() -> OutgoingPost {
    OutgoingPost {
        text: "Harbour board approves new ferry schedule https://tidewaterledger.example/news/ferry #LocalNews".into(),
        link: Some("https://tidewaterledger.example/news/ferry".into()),
        title: "Harbour board approves new ferry schedule".into(),
        summary: "The board voted 5-2.".into(),
        image_url: None,
        idempotency_key: "key-123".into(),
    }
}

fn body_json(r: &Request) -> Value {
    serde_json::from_slice(&r.body).unwrap()
}

async fn received_json(server: &MockServer, path_suffix: &str) -> Vec<Value> {
    server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .filter(|r| r.url.path().ends_with(path_suffix))
        .map(body_json)
        .collect()
}

// ---------------------------------------------------------------------------
// Discord
// ---------------------------------------------------------------------------

async fn discord_with(status: u16, body: Value, headers: &[(&str, &str)]) -> (MockServer, Discord) {
    let server = MockServer::start().await;
    let mut resp = ResponseTemplate::new(status).set_body_json(body);
    for (k, v) in headers {
        resp = resp.insert_header(*k, *v);
    }
    Mock::given(method("POST"))
        .and(path("/api/webhooks/42/hook-token"))
        .respond_with(resp)
        .mount(&server)
        .await;
    let d = Discord::new(
        client(),
        &format!("{}/api/webhooks/42/hook-token", server.uri()),
        None,
        true,
    );
    (server, d)
}

#[tokio::test]
async fn discord_200() {
    let (server, d) = discord_with(
        200,
        json!({"id": "999", "channel_id": "7", "guild_id": "1"}),
        &[],
    )
    .await;
    let p = d.post(&post()).await.unwrap();
    assert_eq!(p.remote_id, "999");
    assert_eq!(
        p.url.as_deref(),
        Some("https://discord.com/channels/1/7/999")
    );
    let bodies = received_json(&server, "hook-token").await;
    insta::assert_json_snapshot!("discord_body", bodies[0]);
    let reqs = server.received_requests().await.unwrap();
    assert_eq!(reqs[0].url.query(), Some("wait=true"));
}

#[tokio::test]
async fn discord_429_uses_retry_after() {
    let (_s, d) = discord_with(
        429,
        json!({"message": "You are being rate limited.", "retry_after": 3.2}),
        &[("retry-after", "4")],
    )
    .await;
    match d.post(&post()).await.unwrap_err() {
        SendError::RateLimited { retry_after, .. } => {
            assert_eq!(retry_after, Some(Duration::from_secs(4)))
        }
        e => panic!("{e:?}"),
    }
    let (_s, d) = discord_with(429, json!({"retry_after": 3.2}), &[]).await;
    match d.post(&post()).await.unwrap_err() {
        SendError::RateLimited { retry_after, .. } => {
            assert_eq!(retry_after, Some(Duration::from_secs(4)))
        }
        e => panic!("{e:?}"),
    }
}

#[tokio::test]
async fn discord_500_is_transient() {
    let (_s, d) = discord_with(500, json!({"message": "oops"}), &[]).await;
    assert!(matches!(
        d.post(&post()).await.unwrap_err(),
        SendError::Transient {
            status: Some(500),
            ..
        }
    ));
}

#[tokio::test]
async fn discord_401_is_permanent_and_hides_token() {
    let (_s, d) = discord_with(
        401,
        json!({"message": "Invalid Webhook Token hook-token"}),
        &[],
    )
    .await;
    let e = d.post(&post()).await.unwrap_err();
    assert!(matches!(
        e,
        SendError::Permanent {
            status: Some(401),
            ..
        }
    ));
    assert!(!e.to_string().contains("hook-token"), "{e}");
    assert_eq!(
        d.find_existing("x", "k").await.unwrap(),
        Lookup::Unsupported
    );
}

// ---------------------------------------------------------------------------
// Telegram
// ---------------------------------------------------------------------------

const TG_TOKEN: &str = "123456:TEST-token";

async fn telegram_with(
    status: u16,
    body: Value,
    headers: &[(&str, &str)],
) -> (MockServer, Telegram) {
    let server = MockServer::start().await;
    let mut resp = ResponseTemplate::new(status).set_body_json(body);
    for (k, v) in headers {
        resp = resp.insert_header(*k, *v);
    }
    Mock::given(method("POST"))
        .and(path(format!("/bot{TG_TOKEN}/sendMessage")))
        .respond_with(resp)
        .mount(&server)
        .await;
    let t = Telegram::new(client(), &server.uri(), TG_TOKEN, "@tidewater_ledger", true);
    (server, t)
}

#[tokio::test]
async fn telegram_200() {
    let (server, t) = telegram_with(
        200,
        json!({"ok": true, "result": {"message_id": 55, "chat": {"username": "tidewater_ledger"}}}),
        &[],
    )
    .await;
    let p = t.post(&post()).await.unwrap();
    assert_eq!(p.remote_id, "55");
    assert_eq!(p.url.as_deref(), Some("https://t.me/tidewater_ledger/55"));
    let bodies = received_json(&server, "sendMessage").await;
    insta::assert_json_snapshot!("telegram_body", bodies[0]);
}

#[tokio::test]
async fn telegram_429_reads_retry_after_field() {
    let (_s, t) = telegram_with(
        429,
        json!({"ok": false, "error_code": 429, "description": "Too Many Requests: retry after 17", "parameters": {"retry_after": 17}}),
        &[],
    )
    .await;
    match t.post(&post()).await.unwrap_err() {
        SendError::RateLimited {
            retry_after,
            message,
            ..
        } => {
            assert_eq!(retry_after, Some(Duration::from_secs(17)));
            assert!(message.contains("Too Many Requests"));
        }
        e => panic!("{e:?}"),
    }
}

#[tokio::test]
async fn telegram_500_and_401() {
    let (_s, t) = telegram_with(500, json!({"ok": false, "description": "Internal"}), &[]).await;
    assert!(matches!(
        t.post(&post()).await.unwrap_err(),
        SendError::Transient { .. }
    ));
    let (_s, t) = telegram_with(
        401,
        json!({"ok": false, "error_code": 401, "description": "Unauthorized"}),
        &[],
    )
    .await;
    let e = t.post(&post()).await.unwrap_err();
    assert!(matches!(
        e,
        SendError::Permanent {
            status: Some(401),
            ..
        }
    ));
    assert!(!e.to_string().contains(TG_TOKEN));
}

#[tokio::test]
async fn telegram_connection_refused_is_transient_without_token() {
    // Nothing listens on this port.
    let t = Telegram::new(client(), "http://127.0.0.1:9", TG_TOKEN, "@c", true);
    let e = t.post(&post()).await.unwrap_err();
    assert!(matches!(e, SendError::Transient { .. }), "{e:?}");
    assert!(!format!("{e:?}").contains("TEST-token"));
}

// ---------------------------------------------------------------------------
// Mastodon
// ---------------------------------------------------------------------------

#[tokio::test]
async fn mastodon_sends_idempotency_key() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/v1/statuses"))
        .and(header("Idempotency-Key", "key-123"))
        .and(header("authorization", "Bearer masto-token"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"id": "1100", "url": "https://toot.example/@ledger/1100"})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let m = Mastodon::new(client(), &server.uri(), "masto-token", Some("unlisted"));
    let p = m.post(&post()).await.unwrap();
    assert_eq!(p.remote_id, "1100");
    let bodies = received_json(&server, "/statuses").await;
    insta::assert_json_snapshot!("mastodon_body", bodies[0]);
    assert_eq!(
        m.find_existing("x", "key-123").await.unwrap(),
        Lookup::ResendSafe
    );
}

#[tokio::test]
async fn mastodon_429_reads_reset_header() {
    let server = MockServer::start().await;
    let reset = (chrono::Utc::now() + chrono::Duration::seconds(120)).to_rfc3339();
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("x-ratelimit-reset", reset.as_str())
                .set_body_json(json!({"error": "Too many requests"})),
        )
        .mount(&server)
        .await;
    let m = Mastodon::new(client(), &server.uri(), "t0ken", None);
    match m.post(&post()).await.unwrap_err() {
        SendError::RateLimited {
            retry_after: Some(d),
            ..
        } => assert!((100..=121).contains(&d.as_secs()), "{d:?}"),
        e => panic!("{e:?}"),
    }
}

// ---------------------------------------------------------------------------
// Bluesky
// ---------------------------------------------------------------------------

async fn bluesky_server() -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/xrpc/com.atproto.server.createSession"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "accessJwt": "jwt-1", "refreshJwt": "r-1", "did": "did:plc:abc123", "handle": "tidewaterledger.example"
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/xrpc/com.atproto.repo.createRecord"))
        .and(header("authorization", "Bearer jwt-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "uri": "at://did:plc:abc123/app.bsky.feed.post/3kxyz", "cid": "bafy"
        })))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/xrpc/com.atproto.repo.uploadBlob"))
        .and(header("content-type", "image/png"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "blob": {"$type": "blob", "ref": {"$link": "bafkthumb"}, "mimeType": "image/png", "size": 8}
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/news/ferry"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/html")
                .set_body_string(
                    r#"<html><head><meta property="og:title" content="Ferry schedule approved">
            <meta property="og:description" content="New times start in March.">
            <meta property="og:image" content="/img/ferry.png"></head></html>"#,
                ),
        )
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/img/ferry.png"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "image/png")
                .set_body_bytes(b"\x89PNG....".to_vec()),
        )
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn bluesky_post_with_card_and_facets() {
    let server = bluesky_server().await;
    let link = format!("{}/news/ferry", server.uri());
    let mut p = post();
    p.text = format!("Ferry schedule approved ☕ {link} #LocalNews");
    p.link = Some(link.clone());
    let b = Bluesky::new(
        client(),
        &server.uri(),
        "tidewaterledger.example",
        "app-pass",
        true,
    )
    .with_fixed_time("2026-12-02T10:00:00.000Z");
    let posted = b.post(&p).await.unwrap();
    assert_eq!(
        posted.url.as_deref(),
        Some("https://bsky.app/profile/tidewaterledger.example/post/3kxyz")
    );

    // The server port changes between runs; normalise it for the snapshot.
    let normalise = |v: &Value| -> Value {
        serde_json::from_str(&v.to_string().replace(&server.uri(), "http://mock")).unwrap()
    };
    let session = received_json(&server, "createSession").await;
    assert_eq!(session.len(), 1);
    let create = received_json(&server, "createRecord").await;
    // Byte offsets depend on the port's length, so show what each facet covers.
    let mut shown = create[0].clone();
    let text = create[0]["record"]["text"].as_str().unwrap().to_string();
    for f in shown["record"]["facets"].as_array_mut().unwrap() {
        let s = f["index"]["byteStart"].as_u64().unwrap() as usize;
        let e = f["index"]["byteEnd"].as_u64().unwrap() as usize;
        f["index"] = json!({ "covers": &text[s..e] });
    }
    insta::assert_json_snapshot!("bluesky_create_record", normalise(&shown));

    let record = &create[0]["record"];
    let text = record["text"].as_str().unwrap();
    for f in record["facets"].as_array().unwrap() {
        let s = f["index"]["byteStart"].as_u64().unwrap() as usize;
        let e = f["index"]["byteEnd"].as_u64().unwrap() as usize;
        assert!(text.is_char_boundary(s) && text.is_char_boundary(e));
    }
}

#[tokio::test]
async fn bluesky_renews_expired_session() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/xrpc/com.atproto.server.createSession"))
        .respond_with(ResponseTemplate::new(200).set_body_json(
            json!({"accessJwt": "jwt-1", "did": "did:plc:abc", "handle": "h.example"}),
        ))
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/xrpc/com.atproto.repo.createRecord"))
        .respond_with(
            ResponseTemplate::new(400)
                .set_body_json(json!({"error": "ExpiredToken", "message": "Token has expired"})),
        )
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/xrpc/com.atproto.repo.createRecord"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"uri": "at://did:plc:abc/app.bsky.feed.post/1"})),
        )
        .mount(&server)
        .await;
    let b = Bluesky::new(client(), &server.uri(), "h.example", "pw", false);
    b.post(&post()).await.unwrap();
    assert_eq!(received_json(&server, "createSession").await.len(), 2);
}

#[tokio::test]
async fn bluesky_finds_existing_post_by_link() {
    let server = bluesky_server().await;
    Mock::given(method("GET"))
        .and(path("/xrpc/app.bsky.feed.getAuthorFeed"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"feed": [
            {"post": {"uri": "at://did:plc:abc123/app.bsky.feed.post/old", "record": {"text": "other"}}},
            {"post": {"uri": "at://did:plc:abc123/app.bsky.feed.post/3kxyz", "record": {"text": "x", "embed": {"external": {"uri": "https://t.example/a"}}}}}
        ]})))
        .mount(&server)
        .await;
    let b = Bluesky::new(
        client(),
        &server.uri(),
        "tidewaterledger.example",
        "pw",
        false,
    );
    match b.find_existing("https://t.example/a", "k").await.unwrap() {
        Lookup::Found { remote_id, .. } => assert!(remote_id.ends_with("3kxyz")),
        other => panic!("{other:?}"),
    }
    assert_eq!(
        b.find_existing("https://t.example/none", "k")
            .await
            .unwrap(),
        Lookup::NotFound
    );
}

// ---------------------------------------------------------------------------
// Threads
// ---------------------------------------------------------------------------

#[tokio::test]
async fn threads_two_step_publish_and_quota() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/77/threads"))
        .and(body_string_contains("media_type=TEXT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": "container-1"})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/77/threads_publish"))
        .and(body_string_contains("creation_id=container-1"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"id": "post-9"})))
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/77/threads_publishing_limit"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"data": [{"quota_usage": 250, "config": {"quota_total": 250, "quota_duration": 86400}}]})))
        .mount(&server)
        .await;
    let t = Threads::new(client(), &server.uri(), "77", "th-token", true);
    assert_eq!(t.post(&post()).await.unwrap().remote_id, "post-9");
    let q = t.quota().await.unwrap().unwrap();
    assert_eq!((q.used, q.total), (250, 250));
}

#[tokio::test]
async fn threads_graph_rate_limit_code() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path_regex("/77/threads$"))
        .respond_with(ResponseTemplate::new(400).set_body_json(
            json!({"error": {"message": "Application request limit reached", "code": 4}}),
        ))
        .mount(&server)
        .await;
    let t = Threads::new(client(), &server.uri(), "77", "th-token", true);
    assert!(matches!(
        t.post(&post()).await.unwrap_err(),
        SendError::RateLimited { .. }
    ));
}

// ---------------------------------------------------------------------------
// X
// ---------------------------------------------------------------------------

fn x_keys() -> Keys {
    Keys {
        consumer_key: "ck".into(),
        consumer_secret: "cs".into(),
        access_token: "at".into(),
        access_secret: "as".into(),
    }
}

#[tokio::test]
async fn x_posts_signed_tweet() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/2/tweets"))
        .and(header_exists("authorization"))
        .respond_with(
            ResponseTemplate::new(201).set_body_json(json!({"data": {"id": "1800", "text": "x"}})),
        )
        .mount(&server)
        .await;
    let x = X::new(client(), &server.uri(), x_keys());
    let p = x.post(&post()).await.unwrap();
    assert_eq!(p.url.as_deref(), Some("https://x.com/i/web/status/1800"));
    let reqs = server.received_requests().await.unwrap();
    let auth = reqs[0]
        .headers
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        auth.starts_with("OAuth ")
            && auth.contains("oauth_signature=")
            && auth.contains("oauth_token=\"at\"")
    );
    assert_eq!(body_json(&reqs[0]), json!({"text": post().text}));
}

#[tokio::test]
async fn x_429_reads_reset_epoch() {
    let server = MockServer::start().await;
    let reset = (pregona_core::time::now() + 300).to_string();
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("x-rate-limit-reset", reset.as_str())
                .set_body_json(json!({"title": "Too Many Requests"})),
        )
        .mount(&server)
        .await;
    let x = X::new(client(), &server.uri(), x_keys());
    match x.post(&post()).await.unwrap_err() {
        SendError::RateLimited {
            retry_after: Some(d),
            ..
        } => assert!((295..=301).contains(&d.as_secs())),
        e => panic!("{e:?}"),
    }
}
