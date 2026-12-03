//! Command implementations: load config, call the engine, print.

use crate::Exit;
use crate::cli::{AuthCmd, Cli, Command, Global, LogState, ReviewCmd};
use crate::output::{Out, short, when};
use anyhow::{Context, Result, anyhow, bail};
use pregona_adapters::DefaultFactory;
use pregona_core::Platform;
use pregona_core::adapter::AdapterFactory;
use pregona_core::config::{
    self, CredentialSet, PipeFile, ResolvedTarget, StoredCredential, load_dir, process_env,
    resolve_target,
};
use pregona_core::engine::{self, Engine, RunOptions, RunReport};
use pregona_core::secrets::{KEY_ENV, SecretKey};
use pregona_core::store::{DEFAULT_WORKSPACE as WS, DeliveryState, LogFilter, Store};
use pregona_core::time::now;
use std::collections::{BTreeMap, HashMap};
use std::io::{BufRead, Write};
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

pub const EXAMPLE_PIPE: &str = include_str!("../../../examples/pipes/example.yaml");

pub async fn dispatch(cli: Cli, out: Out) -> Result<u8> {
    let g = cli.global;
    match cli.command {
        Command::Init => init(&g, out).await,
        Command::Check { no_auth } => check(&g, out, no_auth).await,
        Command::Preview { pipe, item } => preview(&g, out, &pipe, &item).await,
        Command::Run {
            once: _,
            pipe,
            dry_run,
            force,
        } => {
            if dry_run {
                dry_run_cmd(&g, out, pipe.as_deref()).await
            } else {
                run_once(&g, out, pipe.as_deref(), force).await
            }
        }
        Command::Watch { pipe } => watch_cmd(&g, out, pipe.as_deref()).await,
        Command::Status => status(&g, out).await,
        Command::Log { state, pipe, limit } => log(&g, out, state, pipe, limit).await,
        Command::Retry {
            delivery_id,
            failed: _,
            pipe,
        } => retry(&g, out, delivery_id, pipe.as_deref()).await,
        Command::Review(cmd) => review(&g, out, cmd).await,
        Command::Backfill { pipe, last, yes } => backfill(&g, out, &pipe, last, yes).await,
        Command::Auth(cmd) => auth(&g, out, cmd).await,
        Command::Backup { file } => backup(&g, out, &file).await,
    }
}

// ---------------------------------------------------------------------------
// Shared setup
// ---------------------------------------------------------------------------

/// Load and validate the pipes directory. Any error is a config error (exit 1).
fn load_config(g: &Global, out: Out) -> Result<Vec<PipeFile>> {
    let (files, errors) = load_dir(&g.pipes);
    if !errors.is_empty() {
        for e in &errors {
            eprintln!("{} {e}", out.paint("error:", "31"));
        }
        return Err(Exit(1).into());
    }
    if files.is_empty() {
        eprintln!(
            "{} no pipe files in {} (run `pregona init` to create an example)",
            out.paint("error:", "31"),
            g.pipes.display()
        );
        return Err(Exit(1).into());
    }
    Ok(files)
}

fn select<'a>(files: &'a [PipeFile], name: &str) -> Result<&'a PipeFile> {
    files.iter().find(|f| f.pipe.name == name).ok_or_else(|| {
        let names: Vec<&str> = files.iter().map(|f| f.pipe.name.as_str()).collect();
        anyhow!("no pipe named `{name}` (pipes: {})", names.join(", "))
    })
}

async fn open_store(g: &Global) -> Result<Store> {
    Store::open(&g.db)
        .await
        .with_context(|| format!("cannot open state database {}", g.db.display()))
}

/// Existing state only; commands that read state should not create it.
async fn open_existing(g: &Global) -> Result<Store> {
    if !g.db.exists() {
        bail!(
            "no state database at {} yet (run `pregona init` or `pregona run --once`)",
            g.db.display()
        );
    }
    open_store(g).await
}

/// Decrypt stored credentials when `PREGONA_KEY` is set.
async fn credentials(store: &Store, out: Out, needed: bool) -> Result<CredentialSet> {
    let mut set = CredentialSet::new();
    let key = SecretKey::from_env()?;
    let rows = store.credential_rows(WS).await?;
    let Some(key) = key else {
        if needed && !rows.is_empty() {
            out.warn(&format!(
                "{KEY_ENV} is not set, so stored credentials (`auth:`) cannot be used"
            ));
        }
        return Ok(set);
    };
    for r in rows {
        match key.open(r.platform, &r.nonce, &r.ciphertext) {
            Ok(fields) => {
                set.insert(
                    r.name,
                    StoredCredential {
                        platform: r.platform,
                        fields,
                    },
                );
            }
            Err(e) => out.warn(&format!("credential `{}`: {e}", r.name)),
        }
    }
    Ok(set)
}

fn uses_auth(files: &[PipeFile]) -> bool {
    files
        .iter()
        .any(|f| f.pipe.targets.iter().any(|t| t.auth.is_some()))
}

async fn engine_for(
    g: &Global,
    out: Out,
    files: &[PipeFile],
    only: Option<&str>,
) -> Result<Engine> {
    let store = open_store(g).await?;
    let creds = credentials(&store, out, uses_auth(files)).await?;
    let mut e = Engine::new(store, WS, Arc::new(DefaultFactory::new()));
    let loaded = match only {
        Some(name) => {
            let f = select(files, name)?;
            if !f.pipe.enabled {
                bail!("pipe `{name}` has `enabled: false`");
            }
            e.load_only(std::slice::from_ref(f), &process_env, &creds)
                .await
        }
        None => e.load(files, &process_env, &creds).await,
    };
    if let Err(errs) = loaded {
        for msg in errs.0 {
            eprintln!("{} {msg}", out.paint("error:", "31"));
        }
        return Err(Exit(1).into());
    }
    Ok(e)
}

/// A shutdown flag set by SIGINT or SIGTERM.
fn shutdown_signal() -> watch::Receiver<bool> {
    let (tx, rx) = watch::channel(false);
    tokio::spawn(async move {
        wait_for_signal().await;
        tracing::info!("shutdown requested; finishing the current request");
        let _ = tx.send(true);
    });
    rx
}

#[cfg(unix)]
async fn wait_for_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    match signal(SignalKind::terminate()) {
        Ok(mut term) => {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
        }
        Err(_) => {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

#[cfg(not(unix))]
async fn wait_for_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

fn confirm(prompt: &str) -> Result<bool> {
    eprint!("{prompt} [y/N] ");
    std::io::stderr().flush()?;
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line)?;
    Ok(matches!(
        line.trim().to_ascii_lowercase().as_str(),
        "y" | "yes"
    ))
}

// ---------------------------------------------------------------------------
// init
// ---------------------------------------------------------------------------

async fn init(g: &Global, out: Out) -> Result<u8> {
    let mut created = Vec::new();
    let mut kept = Vec::new();
    if !g.pipes.exists() {
        std::fs::create_dir_all(&g.pipes)
            .with_context(|| format!("cannot create {}", g.pipes.display()))?;
        created.push(g.pipes.display().to_string());
    }
    let example = g.pipes.join("example.yaml");
    if example.exists() {
        kept.push(example.display().to_string());
    } else {
        // create_new never overwrites, even if the file appears meanwhile.
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&example)
            .with_context(|| format!("cannot create {}", example.display()))?;
        f.write_all(EXAMPLE_PIPE.as_bytes())?;
        created.push(example.display().to_string());
    }
    if g.db.exists() {
        kept.push(g.db.display().to_string());
    } else {
        open_store(g).await?.close().await;
        created.push(g.db.display().to_string());
    }
    if out.json {
        out.print_json(&serde_json::json!({ "created": created, "kept": kept }))?;
    } else {
        for c in &created {
            println!("created {c}");
        }
        for k in &kept {
            println!("kept    {k} (already exists)");
        }
        println!(
            "\nNext: edit {}, set `enabled: true`, then run `pregona check`.",
            example.display()
        );
    }
    Ok(0)
}

// ---------------------------------------------------------------------------
// check
// ---------------------------------------------------------------------------

#[derive(serde::Serialize)]
struct CheckResult {
    file: String,
    pipe: Option<String>,
    target: Option<String>,
    ok: bool,
    message: String,
}

async fn check(g: &Global, out: Out, no_auth: bool) -> Result<u8> {
    let (files, errors) = load_dir(&g.pipes);
    let mut results: Vec<CheckResult> = errors
        .iter()
        .map(|e| CheckResult {
            file: e.to_string_location(),
            pipe: None,
            target: None,
            ok: false,
            message: e.message.clone(),
        })
        .collect();

    let store = if g.db.exists() {
        Some(open_store(g).await?)
    } else {
        None
    };
    let creds = match &store {
        Some(s) => credentials(s, out, uses_auth(&files)).await?,
        None => CredentialSet::new(),
    };

    let mut resolved: Vec<(String, ResolvedTarget)> = Vec::new();
    for f in &files {
        let p = &f.pipe;
        let file = f.path.display().to_string();
        if let Err(e) = config::resolve_feed_url(p, &process_env) {
            results.push(CheckResult {
                file: file.clone(),
                pipe: Some(p.name.clone()),
                target: None,
                ok: !p.enabled,
                message: format!("source: {e}"),
            });
        }
        for t in &p.targets {
            match resolve_target(p, t, &process_env, &creds) {
                Ok(r) => resolved.push((file.clone(), r)),
                Err(e) => results.push(CheckResult {
                    file: file.clone(),
                    pipe: Some(p.name.clone()),
                    target: Some(t.name.clone()),
                    // A disabled pipe may legitimately lack its secrets.
                    ok: !p.enabled,
                    message: if p.enabled {
                        e.to_string()
                    } else {
                        format!("{e} (pipe is disabled)")
                    },
                }),
            }
        }
    }

    let config_ok = results.iter().all(|r| r.ok);
    if config_ok && !no_auth {
        let factory = DefaultFactory::new();
        for (file, t) in &resolved {
            let enabled = files
                .iter()
                .any(|f| f.pipe.name == t.pipe && f.pipe.enabled);
            if !enabled {
                continue;
            }
            let res =
                tokio::time::timeout(Duration::from_secs(30), Engine::check_auth(&factory, t))
                    .await
                    .unwrap_or_else(|_| Err("timed out".into()));
            results.push(CheckResult {
                file: file.clone(),
                pipe: Some(t.pipe.clone()),
                target: Some(t.name.clone()),
                ok: res.is_ok(),
                message: match res {
                    Ok(who) => format!("{} auth OK: {who}", t.platform.display_name()),
                    Err(e) => format!("{} auth failed: {e}", t.platform.display_name()),
                },
            });
        }
    }

    let ok = results.iter().all(|r| r.ok);
    if out.json {
        out.print_json(&serde_json::json!({ "ok": ok, "pipes": files.len(), "results": results }))?;
    } else {
        for r in &results {
            let label = match (&r.pipe, &r.target) {
                (Some(p), Some(t)) => format!("{}: pipe `{p}` target `{t}`: ", r.file),
                (Some(p), None) => format!("{}: pipe `{p}`: ", r.file),
                _ => format!("{}: ", r.file),
            };
            let tag = if !r.ok {
                out.paint("error:", "31")
            } else if r.message.ends_with("(pipe is disabled)") {
                out.paint("note:", "2")
            } else {
                out.paint("ok:", "32")
            };
            println!("{tag} {label}{}", r.message);
        }
        if ok {
            let auth_note = if no_auth { " (auth not checked)" } else { "" };
            println!("{} pipe file(s) OK{auth_note}", files.len());
        }
    }
    Ok(if ok { 0 } else { 1 })
}

trait Located {
    fn to_string_location(&self) -> String;
}

impl Located for config::ConfigError {
    fn to_string_location(&self) -> String {
        let mut s = self.file.display().to_string();
        if let Some(l) = self.line {
            s.push_str(&format!(":{l}"));
            if let Some(c) = self.column {
                s.push_str(&format!(":{c}"));
            }
        }
        s
    }
}

// ---------------------------------------------------------------------------
// preview
// ---------------------------------------------------------------------------

async fn preview(g: &Global, out: Out, pipe: &str, item: &str) -> Result<u8> {
    let files = load_config(g, out)?;
    let f = select(&files, pipe)?;
    let url =
        config::resolve_feed_url(&f.pipe, &process_env).map_err(|e| anyhow!("source: {e}"))?;
    let client = pregona_core::http::client();
    let items = match pregona_core::feed::fetch(&client, &url, None, None).await {
        Ok(pregona_core::feed::FetchResult::Fetched { items, .. }) => items,
        Ok(pregona_core::feed::FetchResult::NotModified) => vec![],
        Err(e) => {
            eprintln!("{} pipe `{pipe}`: {e}", out.paint("error:", "31"));
            return Ok(3);
        }
    };
    let items = engine::newest_first(items);
    let n: usize = if item == "latest" {
        1
    } else {
        item.parse()
            .ok()
            .filter(|n| *n >= 1)
            .ok_or_else(|| anyhow!("--item must be `latest` or a number from 1"))?
    };
    let Some(chosen) = items.get(n - 1) else {
        bail!("the feed has {} item(s); there is no item {n}", items.len());
    };
    let posts = engine::preview_posts(&f.pipe, &f.pipe.targets, chosen);
    if out.json {
        out.print_json(&serde_json::json!({ "pipe": pipe, "item": chosen, "posts": posts }))?;
        return Ok(0);
    }
    println!("{} {}", out.paint("item:", "1"), chosen.title);
    if let Some(l) = &chosen.link {
        println!("      {l}");
    }
    for p in &posts {
        println!();
        let count = match p.count {
            Some(c) if c > p.limit => out.paint(&format!("{c}/{}", p.limit), "31"),
            Some(c) => format!("{c}/{}", p.limit),
            None => format!("?/{}", p.limit),
        };
        let mut meta = vec![count];
        if p.truncated {
            meta.push("title shortened to fit".into());
        }
        if let Some(cost) = p.x_cost_usd {
            meta.push(format!("est. X cost ${cost:.3}"));
        }
        println!(
            "{} ({}) · {}",
            out.paint(&format!("── {}", p.destination), "1"),
            p.platform,
            meta.join(" · ")
        );
        if let Some(note) = &p.note {
            println!("   {}", out.paint(note, "33"));
        }
        match (&p.text, &p.error) {
            (Some(t), _) => {
                for line in t.lines() {
                    println!("   {line}");
                }
            }
            (None, Some(e)) => println!("   {}", out.paint(&format!("error: {e}"), "31")),
            _ => {}
        }
    }
    Ok(0)
}

// ---------------------------------------------------------------------------
// run / watch
// ---------------------------------------------------------------------------

fn print_report(out: Out, r: &RunReport, quiet_when_idle: bool) {
    for s in &r.safe_starts {
        println!(
            "{}: first run, marked {} item(s) as seen and posted nothing. To post some of them: pregona backfill {} --last <n>",
            s.pipe, s.items_marked, s.pipe
        );
    }
    for f in &r.feed_errors {
        eprintln!(
            "{} {}: feed: {}",
            out.paint("error:", "31"),
            f.pipe,
            f.error
        );
    }
    let line = |label: &str, code: &str, s: &engine::SentSummary| {
        let mut l = format!(
            "{} #{} {} → {}  \"{}\"",
            out.paint(&format!("{label:<8}"), code),
            s.delivery_id,
            s.pipe,
            s.destination,
            short(&s.title, 60)
        );
        if let Some(d) = &s.detail {
            l.push_str(&format!("  {d}"));
        }
        if let Some(n) = s.next_attempt_at {
            l.push_str(&format!("  (next try {})", when(Some(n))));
        }
        l
    };
    for s in &r.posted {
        println!("{}", line("posted", "32", s));
    }
    for s in &r.retrying {
        println!("{}", line("retrying", "33", s));
    }
    for s in &r.skipped {
        println!("{}", line("skipped", "2", s));
    }
    for s in &r.failed {
        println!("{}", line("failed", "31", s));
    }
    for w in &r.warnings {
        out.warn(w);
    }
    let idle = r.new_items == 0
        && r.posted.is_empty()
        && r.retrying.is_empty()
        && r.failed.is_empty()
        && r.skipped.is_empty();
    if !(quiet_when_idle && idle) {
        println!(
            "{} feed(s) checked, {} new item(s), {} posted, {} retrying, {} failed{}",
            r.feeds_checked,
            r.new_items,
            r.posted.len(),
            r.retrying.len(),
            r.failed.len(),
            if r.deferred > 0 {
                format!(", {} waiting on a budget or rate limit", r.deferred)
            } else {
                String::new()
            }
        );
    }
}

async fn run_once(g: &Global, out: Out, pipe: Option<&str>, force: bool) -> Result<u8> {
    let files = load_config(g, out)?;
    let engine = engine_for(g, out, &files, pipe).await?;
    let shutdown = shutdown_signal();
    let opts = RunOptions {
        pipe: pipe.map(str::to_string),
        force_poll: force,
    };
    let report = engine.run_cycle(&opts, &shutdown).await;
    let released = engine.release_leases().await;
    engine.store().close().await;
    let report = report?;
    released?;
    if out.json {
        out.print_json(&serde_json::json!({ "report": report, "exit_code": report.exit_code() }))?;
    } else {
        print_report(out, &report, false);
    }
    Ok(report.exit_code() as u8)
}

async fn dry_run_cmd(g: &Global, out: Out, pipe: Option<&str>) -> Result<u8> {
    let files = load_config(g, out)?;
    if let Some(p) = pipe {
        select(&files, p)?;
    }
    let store = Store::open_read_only(&g.db).await?;
    let report = engine::dry_run(store.as_ref(), WS, &files, pipe, &process_env).await?;
    if out.json {
        out.print_json(&report)?;
        return Ok(report.exit_code() as u8);
    }
    println!(
        "{}",
        out.paint("dry run: nothing is written and nothing is posted", "2")
    );
    for p in &report.pipes {
        match p.status.as_str() {
            "ok" if p.items.is_empty() => println!("{}: no new items", p.pipe),
            "ok" => {
                println!("{}: {} new item(s)", p.pipe, p.items.len());
                for item in &p.items {
                    println!("  \"{}\"", short(&item.title, 70));
                    for post in &item.posts {
                        print_would_post(out, post, "    ");
                    }
                }
            }
            "not_modified" => println!("{}: feed not modified", p.pipe),
            "error" => eprintln!(
                "{} {}: {}",
                out.paint("error:", "31"),
                p.pipe,
                p.detail.clone().unwrap_or_default()
            ),
            _ => println!(
                "{}: {}",
                p.pipe,
                p.detail.clone().unwrap_or_else(|| p.status.clone())
            ),
        }
    }
    if !report.due.is_empty() {
        println!("already queued and due:");
        for d in &report.due {
            println!(
                "  #{} {} \"{}\"",
                d.delivery_id,
                d.pipe,
                short(&d.title, 60)
            );
            print_would_post(out, &d.post, "    ");
        }
    }
    Ok(report.exit_code() as u8)
}

fn print_would_post(out: Out, p: &engine::PreviewPost, indent: &str) {
    let mut meta = vec![format!("{}/{}", p.count.unwrap_or(0), p.limit)];
    if let Some(c) = p.x_cost_usd {
        meta.push(format!("${c:.3}"));
    }
    if let Some(n) = &p.note {
        meta.push(n.clone());
    }
    println!(
        "{indent}→ {} ({}) [{}]",
        p.destination,
        p.platform,
        meta.join(", ")
    );
    match (&p.text, &p.error) {
        (Some(t), _) => {
            for line in t.lines() {
                println!("{indent}  {}", out.paint(line, "2"));
            }
        }
        (None, Some(e)) => println!("{indent}  {}", out.paint(&format!("error: {e}"), "31")),
        _ => {}
    }
}

/// A cheap fingerprint of the pipes directory, to reload on change.
fn fingerprint(dir: &Path) -> String {
    let mut parts: Vec<String> = std::fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok())
                .filter_map(|e| {
                    let m = e.metadata().ok()?;
                    let modified = m
                        .modified()
                        .ok()?
                        .duration_since(std::time::UNIX_EPOCH)
                        .ok()?
                        .as_nanos();
                    Some(format!("{}:{}:{}", e.path().display(), m.len(), modified))
                })
                .collect()
        })
        .unwrap_or_default();
    parts.sort();
    parts.join("|")
}

async fn watch_cmd(g: &Global, out: Out, pipe: Option<&str>) -> Result<u8> {
    let files = load_config(g, out)?;
    let mut engine = engine_for(g, out, &files, pipe).await?;
    let mut shutdown = shutdown_signal();
    let mut fp = fingerprint(&g.pipes);
    let opts = RunOptions {
        pipe: pipe.map(str::to_string),
        force_poll: false,
    };
    eprintln!(
        "watching {} pipe(s); press Ctrl-C to stop",
        engine.pipes().len()
    );
    let result: Result<()> = async {
        loop {
            let current = fingerprint(&g.pipes);
            if current != fp {
                fp = current;
                let (files, errors) = load_dir(&g.pipes);
                if errors.is_empty() {
                    let creds = credentials(engine.store(), out, uses_auth(&files)).await?;
                    let loaded = match pipe {
                        Some(name) => match files.iter().find(|f| f.pipe.name == name) {
                            Some(f) => {
                                engine
                                    .load_only(std::slice::from_ref(f), &process_env, &creds)
                                    .await
                            }
                            None => Err(engine::LoadErrors(vec![format!("pipe `{name}` is gone")])),
                        },
                        None => engine.load(&files, &process_env, &creds).await,
                    };
                    match loaded {
                        Ok(()) => eprintln!("reloaded {} pipe(s)", engine.pipes().len()),
                        Err(e) => out.warn(&format!(
                            "config not reloaded, keeping the previous one:\n{e}"
                        )),
                    }
                } else {
                    let msgs: Vec<String> = errors.iter().map(ToString::to_string).collect();
                    out.warn(&format!(
                        "config not reloaded, keeping the previous one:\n{}",
                        msgs.join("\n")
                    ));
                }
            }

            match engine.run_cycle(&opts, &shutdown).await {
                Ok(report) => {
                    if out.json {
                        if report.feeds_checked > 0
                            || !report.posted.is_empty()
                            || !report.failed.is_empty()
                            || !report.retrying.is_empty()
                        {
                            println!("{}", serde_json::to_string(&report)?);
                        }
                    } else {
                        print_report(out, &report, true);
                    }
                }
                Err(e) => out.warn(&format!("cycle failed: {e}")),
            }
            if *shutdown.borrow() {
                break;
            }
            let next = engine.next_wakeup(pipe).await.unwrap_or(None);
            let secs = next.map(|t| t - now()).unwrap_or(60).clamp(1, 60) as u64;
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(secs)) => {}
                _ = shutdown.changed() => {}
            }
            if *shutdown.borrow() {
                break;
            }
        }
        Ok(())
    }
    .await;
    let released = engine.release_leases().await?;
    if released > 0 {
        eprintln!("released {released} lease(s)");
    }
    engine.store().close().await;
    eprintln!("stopped");
    result?;
    Ok(0)
}

// ---------------------------------------------------------------------------
// status / log
// ---------------------------------------------------------------------------

async fn status(g: &Global, out: Out) -> Result<u8> {
    let files = load_config(g, out)?;
    let store = open_existing(g).await?;
    let st = engine::status(&store, WS, &files, &process_env).await?;
    if out.json {
        out.print_json(&st)?;
        return Ok(0);
    }
    let mut t = out.table(&[
        "Pipe",
        "Last check",
        "Next check",
        "Items 24h",
        "Posted 24h",
        "Queued",
        "Retrying",
        "Failed",
        "Review",
    ]);
    for p in &st {
        let name = if !p.active {
            format!("{} (disabled)", p.pipe)
        } else if !p.initialized {
            format!("{} (not started)", p.pipe)
        } else {
            p.pipe.clone()
        };
        let last = match &p.last_error {
            Some(e) => format!(
                "{}\n{}",
                when(p.last_checked_at),
                out.paint(&short(e, 50), "31")
            ),
            None => when(p.last_checked_at),
        };
        t.add_row(vec![
            name,
            last,
            when(p.next_check_at),
            p.counts.items_24h.to_string(),
            p.counts.posted_24h.to_string(),
            p.counts.queued.to_string(),
            p.counts.retrying.to_string(),
            p.counts.failed.to_string(),
            p.counts.pending_review.to_string(),
        ]);
    }
    println!("{t}");
    let mut d = out.table(&[
        "Pipe",
        "Destination",
        "Platform",
        "Account",
        "Budget",
        "Blocked until",
    ]);
    let mut any = false;
    for p in &st {
        for dest in &p.destinations {
            any = true;
            d.add_row(vec![
                p.pipe.clone(),
                dest.name.clone(),
                dest.platform.to_string(),
                dest.account.clone(),
                dest.budget.clone().unwrap_or_else(|| "-".into()),
                dest.blocked_until
                    .map(|b| when(Some(b)))
                    .unwrap_or_else(|| "-".into()),
            ]);
        }
    }
    if any {
        println!("{d}");
    }
    Ok(0)
}

fn log_state(s: LogState) -> DeliveryState {
    match s {
        LogState::Failed => DeliveryState::Failed,
        LogState::Retrying => DeliveryState::Retrying,
        LogState::Posted => DeliveryState::Posted,
        LogState::Queued => DeliveryState::Queued,
        LogState::Sending => DeliveryState::Sending,
        LogState::Skipped => DeliveryState::Skipped,
        LogState::PendingReview => DeliveryState::PendingReview,
    }
}

async fn log(
    g: &Global,
    out: Out,
    state: Option<LogState>,
    pipe: Option<String>,
    limit: i64,
) -> Result<u8> {
    let store = open_existing(g).await?;
    let rows = store
        .log(
            WS,
            &LogFilter {
                state: state.map(log_state),
                pipe,
                limit,
            },
        )
        .await?;
    if out.json {
        out.print_json(&rows)?;
        return Ok(0);
    }
    if rows.is_empty() {
        println!("no deliveries");
        return Ok(0);
    }
    for r in &rows {
        println!(
            "#{:<5} {} → {} ({})  {}  \"{}\"",
            r.id,
            r.pipe,
            r.destination,
            r.platform,
            out.state(&r.state),
            short(&r.title, 60)
        );
        if let Some(u) = &r.remote_url {
            println!("       {u}");
        }
        if r.state == "retrying" || r.state == "queued" {
            println!("       next attempt {}", when(r.next_attempt_at));
        }
        if r.attempts.is_empty()
            && let Some(e) = &r.last_error
        {
            println!("       {}", out.paint(e, "2"));
        }
        for a in &r.attempts {
            let status = a
                .http_status
                .map(|s| format!("HTTP {s}"))
                .unwrap_or_else(|| "-".into());
            let mut l = format!(
                "       {}  {:<9} {:<8}",
                when(Some(a.started_at)),
                a.outcome,
                status
            );
            if let Some(e) = &a.error {
                l.push_str(&format!("  {}", short(e, 120)));
            }
            if let Some(n) = a.next_retry_at {
                l.push_str(&format!("  next {}", when(Some(n))));
            }
            println!("{}", out.paint(&l, "2"));
        }
    }
    Ok(0)
}

// ---------------------------------------------------------------------------
// retry / review / backfill
// ---------------------------------------------------------------------------

async fn retry(g: &Global, out: Out, id: Option<i64>, pipe: Option<&str>) -> Result<u8> {
    let store = open_existing(g).await?;
    let n = match id {
        Some(id) => {
            store.retry_delivery(WS, id, now()).await?;
            1
        }
        None => store.retry_failed(WS, pipe, now()).await?,
    };
    if out.json {
        out.print_json(&serde_json::json!({ "requeued": n }))?;
    } else {
        println!(
            "requeued {n} deliver{}; they send on the next `pregona run --once`",
            if n == 1 { "y" } else { "ies" }
        );
    }
    Ok(0)
}

async fn review(g: &Global, out: Out, cmd: ReviewCmd) -> Result<u8> {
    let store = open_existing(g).await?;
    match cmd {
        ReviewCmd::List { pipe } => {
            let items = store.review_list(WS, pipe.as_deref()).await?;
            if out.json {
                out.print_json(&items)?;
                return Ok(0);
            }
            if items.is_empty() {
                println!("nothing waiting for review");
                return Ok(0);
            }
            let mut t = out.table(&["Item", "Pipe", "Title", "Published", "Destinations"]);
            for i in &items {
                let dests: Vec<String> = i
                    .destinations
                    .iter()
                    .map(|d| {
                        if d.text_override.is_some() {
                            format!("{} (edited)", d.destination)
                        } else {
                            d.destination.clone()
                        }
                    })
                    .collect();
                t.add_row(vec![
                    i.item_id.to_string(),
                    i.pipe.clone(),
                    format!(
                        "{}\n{}",
                        short(&i.title, 60),
                        i.link.clone().unwrap_or_default()
                    ),
                    when(i.published_at),
                    dests.join(", "),
                ]);
            }
            println!("{t}");
            println!(
                "approve with `pregona review approve <item>`; preview with `pregona preview <pipe>`"
            );
        }
        ReviewCmd::Approve { item, edit } => {
            let mut edits = HashMap::new();
            for e in edit {
                let (dest, text) = e
                    .split_once('=')
                    .ok_or_else(|| anyhow!("--edit takes <destination>=<text>, got `{e}`"))?;
                edits.insert(dest.trim().to_string(), text.replace("\\n", "\n"));
            }
            let n = store.review_approve(WS, item, &edits, now()).await?;
            if out.json {
                out.print_json(&serde_json::json!({ "item": item, "queued": n }))?;
            } else {
                println!(
                    "approved item {item}: {n} deliver{} queued",
                    if n == 1 { "y" } else { "ies" }
                );
            }
        }
        ReviewCmd::Skip { item } => {
            let n = store.review_skip(WS, item, now()).await?;
            if out.json {
                out.print_json(&serde_json::json!({ "item": item, "skipped": n }))?;
            } else {
                println!(
                    "skipped item {item} ({n} deliver{})",
                    if n == 1 { "y" } else { "ies" }
                );
            }
        }
    }
    Ok(0)
}

async fn backfill(g: &Global, out: Out, pipe: &str, last: i64, yes: bool) -> Result<u8> {
    if last < 1 {
        bail!("--last must be at least 1");
    }
    let files = load_config(g, out)?;
    let engine = engine_for(g, out, &files, Some(pipe)).await?;
    let rt = engine
        .pipes()
        .iter()
        .find(|p| p.config.name == pipe)
        .ok_or_else(|| anyhow!("pipe `{pipe}` is not loaded"))?;
    let candidates = engine::backfill_candidates(engine.store(), WS, rt, last).await?;
    if candidates.is_empty() {
        println!(
            "nothing to backfill: pipe `{pipe}` has no items marked seen at its first run (has it run yet?)"
        );
        return Ok(0);
    }
    let dests: Vec<String> = rt.targets.values().map(|t| t.name.clone()).collect();
    if !out.json || !yes {
        println!("{} item(s) to {}:", candidates.len(), dests.join(", "));
        for c in &candidates {
            println!("  {}  \"{}\"", when(c.published_at), short(&c.title, 70));
        }
    }
    if !yes && !confirm("Post these now?")? {
        println!("cancelled");
        return Ok(0);
    }
    let ids: Vec<i64> = candidates.iter().map(|c| c.item_id).collect();
    let created = engine::backfill(engine.store(), WS, rt, &ids).await?;
    if rt.config.review {
        if out.json {
            out.print_json(&serde_json::json!({ "created": created, "review": true }))?;
        } else {
            println!("created {created} deliveries waiting for review (`pregona review list`)");
        }
        return Ok(0);
    }
    let shutdown = shutdown_signal();
    let report = engine
        .run_cycle(
            &RunOptions {
                pipe: Some(pipe.to_string()),
                force_poll: false,
            },
            &shutdown,
        )
        .await;
    engine.release_leases().await?;
    let report = report?;
    if out.json {
        out.print_json(&serde_json::json!({ "created": created, "report": report }))?;
    } else {
        print_report(out, &report, false);
    }
    Ok(report.exit_code() as u8)
}

// ---------------------------------------------------------------------------
// auth / backup
// ---------------------------------------------------------------------------

fn require_key() -> Result<SecretKey> {
    SecretKey::from_env()?.ok_or_else(|| {
        anyhow!("{KEY_ENV} is not set. Set it to a long random value (for example `openssl rand -base64 32`) and keep it safe; it encrypts stored credentials.")
    })
}

fn prompt_line(label: &str) -> Result<String> {
    eprint!("{label}: ");
    std::io::stderr().flush()?;
    let mut line = String::new();
    std::io::stdin().lock().read_line(&mut line)?;
    Ok(line.trim().to_string())
}

async fn auth(g: &Global, out: Out, cmd: AuthCmd) -> Result<u8> {
    match cmd {
        AuthCmd::Add { platform, name } => {
            let platform = Platform::from_str(&platform).map_err(|e| anyhow!(e))?;
            let key = require_key()?;
            let name = name.unwrap_or_else(|| platform.as_str().to_string());
            let mut fields = BTreeMap::new();
            for f in platform.credential_fields() {
                let optional = !platform.required_fields().contains(f);
                let label = if optional {
                    format!("{f} (optional, Enter to skip)")
                } else {
                    f.to_string()
                };
                let value = if platform.is_secret_field(f) {
                    rpassword::prompt_password(format!("{label}: "))?
                } else {
                    prompt_line(&label)?
                };
                let value = value.trim().to_string();
                if value.is_empty() {
                    if optional {
                        continue;
                    }
                    bail!("`{f}` is required");
                }
                fields.insert(f.to_string(), value);
            }
            let (nonce, ct) = key.seal(platform, &fields)?;
            let store = open_store(g).await?;
            store
                .credential_put(WS, &name, platform, &nonce, &ct, now())
                .await?;
            if out.json {
                out.print_json(&serde_json::json!({ "stored": name, "platform": platform }))?;
            } else {
                println!(
                    "stored `{name}` ({platform}). In a pipe, use:\n  - to: {platform}\n    auth: {name}"
                );
                println!("check it with `pregona auth test {name}`");
            }
            Ok(0)
        }
        AuthCmd::List => {
            let store = open_existing(g).await?;
            let list = store.credential_list(WS).await?;
            if out.json {
                out.print_json(&list)?;
                return Ok(0);
            }
            if list.is_empty() {
                println!("no stored credentials");
                return Ok(0);
            }
            let mut t = out.table(&["Name", "Platform", "Created", "Updated"]);
            for c in &list {
                t.add_row(vec![
                    c.name.clone(),
                    c.platform.clone(),
                    when(Some(c.created_at)),
                    when(Some(c.updated_at)),
                ]);
            }
            println!("{t}");
            Ok(0)
        }
        AuthCmd::Test { name } => {
            let _ = require_key()?;
            let store = open_existing(g).await?;
            let creds = credentials(&store, out, true).await?;
            let c = creds.get(&name).ok_or_else(|| {
                anyhow!("no stored credential named `{name}` that {KEY_ENV} can decrypt")
            })?;
            let target =
                ResolvedTarget::new("auth-test", name.clone(), c.platform, c.fields.clone());
            let factory = DefaultFactory::new();
            let adapter = factory.build(&target)?;
            match adapter.check_auth().await {
                Ok(who) => {
                    if out.json {
                        out.print_json(
                            &serde_json::json!({ "name": name, "ok": true, "account": who }),
                        )?;
                    } else {
                        println!(
                            "{} `{name}` ({}): {who}",
                            out.paint("ok:", "32"),
                            c.platform
                        );
                    }
                    Ok(0)
                }
                Err(e) => {
                    if out.json {
                        out.print_json(&serde_json::json!({ "name": name, "ok": false, "error": e.to_string() }))?;
                    } else {
                        eprintln!(
                            "{} `{name}` ({}): {e}",
                            out.paint("error:", "31"),
                            c.platform
                        );
                    }
                    Ok(1)
                }
            }
        }
        AuthCmd::Remove { name } => {
            let store = open_existing(g).await?;
            if !store.credential_delete(WS, &name).await? {
                bail!("no stored credential named `{name}`");
            }
            if out.json {
                out.print_json(&serde_json::json!({ "removed": name }))?;
            } else {
                println!("removed `{name}`");
            }
            Ok(0)
        }
    }
}

async fn backup(g: &Global, out: Out, file: &Path) -> Result<u8> {
    let store = open_existing(g).await?;
    store.backup(WS, file).await?;
    let size = std::fs::metadata(file).map(|m| m.len()).unwrap_or(0);
    if out.json {
        out.print_json(&serde_json::json!({ "backup": file, "bytes": size }))?;
    } else {
        println!("wrote {} ({size} bytes)", file.display());
    }
    Ok(0)
}
