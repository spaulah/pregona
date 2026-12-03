# Pregona

We're building Pregona because small publishers just lost the cheap tools that posted their new articles to social media. IFTTT moved to credit pricing in October, Zapier's price increases drove out long-time customers, and Relay.app shut down. What's left is either expensive or a pile of scripts that each post to only one platform. Pregona is a single Rust program, free and open source, that watches a publisher's feed and posts each new item exactly once to Bluesky, Mastodon, Threads, Telegram, Discord and X. It handles each platform's character limits, rate limits and retries, and shows X's per-post cost before it spends anything. A later paid hosted version would sell convenience: approved platform apps, uptime and alerts for people who don't want to run it themselves.

It is a single static binary. State lives in one SQLite file. There is no server to run.

## Quick start

```sh
pregona init                      # creates ./pipes/example.yaml and .pregona/state.db
$EDITOR pipes/example.yaml        # set your feed and destinations, then `enabled: true`
export BSKY_APP_PASSWORD=...      # secrets come from environment variables
pregona check                     # validate the YAML and test every login
pregona preview example           # see each post, its length, and the X cost
pregona run --once --dry-run      # what would happen, without writing or posting
pregona run --once                # do it
```

The first run of a new pipe marks everything already in the feed as seen and posts nothing. To post some of those items anyway, run `pregona backfill example --last 3`.

## Running it

Pick one:

- **cron or a systemd timer:** `*/10 * * * * cd /srv/pregona && pregona run --once`
- **long-running:** `pregona watch` checks each feed on its own `every` interval. It reloads `pipes/` when files change. On SIGINT or SIGTERM it finishes the request in flight, then exits.
- **GitHub Actions:** copy [`examples/github-action/pregona.yml`](examples/github-action/pregona.yml) into `.github/workflows/`. It runs every 10 minutes and keeps state with `actions/cache`. It reads secrets from the repository.
- **Docker:** `docker build -t pregona .`, then mount your pipes at `/data/pipes`. The image is distroless and its entrypoint is `pregona watch`. Give it `--stop-timeout 60` so an in-flight post can finish.

Exit codes, for alerting:

| Code | Meaning                                                  |
| ---- | -------------------------------------------------------- |
| 0    | OK, including retries that are still pending             |
| 1    | Config or usage error                                    |
| 2    | At least one delivery failed permanently during this run |
| 3    | A feed could not be fetched or parsed                    |

If a run has both failed deliveries and feed errors, it exits with 2.

## A pipe

```yaml
name: ledger-news
source: { feed: https://tidewaterledger.example/feed.xml, every: 5m }
filters: { exclude_categories: [sponsored] }
review: false
targets:
  - to: bluesky
    handle: tidewaterledger.example
    password: ${BSKY_APP_PASSWORD}
    template: "{{ title }} {{ link }}"
    card: true
  - to: mastodon
    instance: https://toot.example
    token: ${MASTODON_TOKEN}
    template: "{{ title }}\n\n{{ summary | truncate(200) }}\n{{ link }} {{ hashtags }}"
  - to: x
    consumer_key: ${X_KEY}
    consumer_secret: ${X_SECRET}
    access_token: ${X_TOKEN}
    access_secret: ${X_TOKEN_SECRET}
    template: "{{ title | truncate(200) }} {{ link }}"
    x_monthly_cap_usd: 25
```

See [`examples/pipes/`](examples/pipes/) for all six platforms and for review mode.

- **Template variables:** `title`, `link`, `summary`, `author`, `categories`, `hashtags`, `published`. The `truncate(n)` filter cuts text to `n` characters.
- **Long posts:** if a post is over the platform's limit, Pregona shortens the title, never the link.
- **Character counting:** X and Mastodon count every URL as 23 characters. Bluesky counts graphemes, so an emoji counts as one.
- **Limits:** Bluesky 300, Mastodon 500, Threads 500, X 280, Telegram 4096, Discord 2000.

### Target fields

| `to:`      | Required                                                                                | Optional                    |
| ---------- | --------------------------------------------------------------------------------------- | --------------------------- |
| `bluesky`  | `handle`, `password` (an app password)                                                  | `service`, `card`           |
| `mastodon` | `instance`, `token`                                                                     | `visibility`                |
| `threads`  | `user_id`, `access_token`                                                               | `card` (link attachment)    |
| `telegram` | `bot_token`, `chat`                                                                     | `card` (link preview)       |
| `discord`  | `webhook`                                                                               | `username`, `card` (embeds) |
| `x`        | `consumer_key`, `consumer_secret`, `access_token`, `access_secret`, `x_monthly_cap_usd` |                             |

Every target also accepts the following fields:

- `name`: needed only when a pipe has two targets on the same platform
- `template`
- `auth`
- `api_base`: for self-hosted servers

### Secrets

Write `${NAME}` anywhere in a value, and Pregona reads `NAME` from the environment. `pregona check` names every variable that is missing.

To keep credentials out of the environment, store them encrypted in the state database:

```sh
export PREGONA_KEY="$(openssl rand -base64 32)"   # keep this safe
pregona auth add mastodon --name ledger-mastodon
pregona auth test ledger-mastodon
```

Then use `auth: ledger-mastodon` in place of `instance` and `token`.

## Commands

| Command                                                             | What it does                                                                                                       |
| ------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| `init`                                                              | Create `./pipes` with an example, plus an empty state DB. Never overwrites existing files.                         |
| `check [--no-auth]`                                                 | Validate every pipe (each error shows file:line:col), report missing env vars, and test each login. Posts nothing. |
| `preview <pipe> [--item latest\|N]`                                 | Show each destination's post, its character count against the limit, and the X cost. Posts nothing.                |
| `run --once [--pipe P] [--dry-run] [--force]`                       | Poll the feeds that are due, then send due deliveries. `--force` polls every feed now.                             |
| `watch [--pipe P]`                                                  | Like `run`, but keeps running.                                                                                     |
| `status`                                                            | Last and next check, counts, and destination budgets for each pipe.                                                |
| `log [--state S] [--pipe P] [--limit N]`                            | Deliveries with their attempts.                                                                                    |
| `retry <id>` / `retry --failed [--pipe P]`                          | Requeue deliveries now.                                                                                            |
| `review list` / `approve <item> [--edit dest=text]` / `skip <item>` | Review queue for pipes with `review: true`.                                                                        |
| `backfill <pipe> --last N [--yes]`                                  | Post the newest N items that were marked seen on the first run.                                                    |
| `auth add\|list\|test\|remove`                                      | Manage stored credentials.                                                                                         |
| `backup <file>`                                                     | Snapshot the database (`VACUUM INTO`).                                                                             |

Global flags:

- `--pipes DIR` (default `./pipes`)
- `--db PATH` (or the `PREGONA_DB` environment variable)
- `--json`
- `-v` and `-vv`: `-vv` shows HTTP traces, with tokens redacted
- `--no-color`

## How it behaves

- **Dedupe.** An item's identity is its guid, or else its link, or else its title plus publish date. SQLite enforces uniqueness. Feeds are fetched with ETag and Last-Modified headers.
- **Exactly once.** Each item gets one delivery per destination. A process claims a delivery with an atomic lease, so two runs that overlap never post the same thing twice. If a send was interrupted, Pregona checks before resending:
  - **Mastodon:** the resend reuses the `Idempotency-Key`.
  - **Bluesky, Threads and X:** Pregona searches the account's recent posts for the link.
  - **Discord webhooks and Telegram bots:** these platforms cannot be checked, so Pregona marks the delivery `failed` and tells you how to retry it.
- **Retries.** Pregona retries after 30 s, 2 min, 10 min, 1 h and 6 h, then gives up. A `Retry-After` header always wins, and after a 429 response the whole destination waits.
- **Budgets.**
  - **X:** a post costs $0.015, or $0.20 if it contains a URL. When `x_monthly_cap_usd` is reached, X posts are skipped and Pregona prints one warning.
  - **Bluesky:** posting stays under 5,000 write points per hour and 35,000 per day.
  - **Threads:** Pregona checks the publishing quota before each post and waits if it is used up.
- **Review mode.** In pipes with `review: true`, nothing posts until someone runs `pregona review approve`.

## Building

```sh
cargo build --release -p pregona
cargo test --workspace
```

The workspace has three crates:

- `crates/core`: the engine
- `crates/adapters`: one module per platform
- `crates/cli`: argument parsing and output only

License: Apache 2.0.
