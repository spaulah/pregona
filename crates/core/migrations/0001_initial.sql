-- Pregona schema. Shared by the CLI (phase 1) and the server (phase 2).
-- Timestamps are Unix seconds (UTC). Every table is scoped by workspace_id;
-- self-hosted installs use the single workspace with id 1.

CREATE TABLE workspaces (
    id          INTEGER PRIMARY KEY,
    name        TEXT    NOT NULL UNIQUE,
    created_at  INTEGER NOT NULL
);

INSERT INTO workspaces (id, name, created_at) VALUES (1, 'default', CAST(strftime('%s', 'now') AS INTEGER));

CREATE TABLE pipes (
    id            INTEGER PRIMARY KEY,
    workspace_id  INTEGER NOT NULL REFERENCES workspaces (id),
    name          TEXT    NOT NULL,
    review        INTEGER NOT NULL DEFAULT 0,
    active        INTEGER NOT NULL DEFAULT 1,
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL,
    UNIQUE (workspace_id, name)
);

-- One row per (pipe, feed URL). Changing a pipe's feed URL creates a new
-- source, which goes through safe start again.
CREATE TABLE sources (
    id               INTEGER PRIMARY KEY,
    workspace_id     INTEGER NOT NULL REFERENCES workspaces (id),
    pipe_id          INTEGER NOT NULL REFERENCES pipes (id) ON DELETE CASCADE,
    kind             TEXT    NOT NULL DEFAULT 'feed',
    url              TEXT    NOT NULL,
    every_secs       INTEGER NOT NULL,
    etag             TEXT,
    last_modified    TEXT,
    initialized_at   INTEGER,
    last_checked_at  INTEGER,
    next_check_at    INTEGER,
    last_status      INTEGER,
    last_error       TEXT,
    created_at       INTEGER NOT NULL,
    UNIQUE (pipe_id, url)
);

CREATE TABLE items (
    id            INTEGER PRIMARY KEY,
    workspace_id  INTEGER NOT NULL REFERENCES workspaces (id),
    source_id     INTEGER NOT NULL REFERENCES sources (id) ON DELETE CASCADE,
    item_key      TEXT    NOT NULL,
    guid          TEXT,
    link          TEXT,
    title         TEXT    NOT NULL DEFAULT '',
    summary       TEXT    NOT NULL DEFAULT '',
    author        TEXT,
    categories    TEXT    NOT NULL DEFAULT '[]',
    image_url     TEXT,
    published_at  INTEGER,
    seen_at       INTEGER NOT NULL,
    -- 1 when safe start (or the age guard) marked the item as seen without posting it
    seeded        INTEGER NOT NULL DEFAULT 0
);

CREATE UNIQUE INDEX items_source_key ON items (source_id, item_key);

CREATE TABLE destinations (
    id             INTEGER PRIMARY KEY,
    workspace_id   INTEGER NOT NULL REFERENCES workspaces (id),
    pipe_id        INTEGER NOT NULL REFERENCES pipes (id) ON DELETE CASCADE,
    name           TEXT    NOT NULL,
    platform       TEXT    NOT NULL CHECK (platform IN ('bluesky', 'mastodon', 'threads', 'telegram', 'discord', 'x')),
    account        TEXT    NOT NULL DEFAULT '',
    active         INTEGER NOT NULL DEFAULT 1,
    -- set from 429 responses: nothing is sent to this destination before this time
    blocked_until  INTEGER,
    created_at     INTEGER NOT NULL,
    UNIQUE (pipe_id, name)
);

CREATE TABLE deliveries (
    id               INTEGER PRIMARY KEY,
    workspace_id     INTEGER NOT NULL REFERENCES workspaces (id),
    item_id          INTEGER NOT NULL REFERENCES items (id) ON DELETE CASCADE,
    destination_id   INTEGER NOT NULL REFERENCES destinations (id) ON DELETE CASCADE,
    state            TEXT    NOT NULL CHECK (state IN ('pending_review', 'queued', 'sending', 'posted', 'retrying', 'failed', 'skipped')),
    text_override    TEXT,
    text             TEXT,
    attempt_count    INTEGER NOT NULL DEFAULT 0,
    next_attempt_at  INTEGER,
    lease_until      INTEGER,
    lease_owner      TEXT,
    -- set right before the platform request goes out; cleared when claimed
    send_started_at  INTEGER,
    idempotency_key  TEXT    NOT NULL,
    remote_id        TEXT,
    remote_url       TEXT,
    last_error       TEXT,
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL,
    posted_at        INTEGER
);

CREATE UNIQUE INDEX deliveries_item_destination ON deliveries (item_id, destination_id);
CREATE INDEX deliveries_due ON deliveries (workspace_id, state, next_attempt_at);

CREATE TABLE attempts (
    id             INTEGER PRIMARY KEY,
    workspace_id   INTEGER NOT NULL REFERENCES workspaces (id),
    delivery_id    INTEGER NOT NULL REFERENCES deliveries (id) ON DELETE CASCADE,
    started_at     INTEGER NOT NULL,
    finished_at    INTEGER,
    http_status    INTEGER,
    outcome        TEXT    NOT NULL,
    error          TEXT,
    next_retry_at  INTEGER
);

CREATE INDEX attempts_delivery ON attempts (delivery_id);

-- Budget ledger. kind: 'x_spend' (amount in USD), 'bsky_points' (write points).
-- Rows are written before a send (a reservation) and removed if the send
-- definitely did not happen.
CREATE TABLE budget_events (
    id              INTEGER PRIMARY KEY,
    workspace_id    INTEGER NOT NULL REFERENCES workspaces (id),
    destination_id  INTEGER NOT NULL REFERENCES destinations (id) ON DELETE CASCADE,
    account         TEXT    NOT NULL,
    kind            TEXT    NOT NULL,
    amount          REAL    NOT NULL,
    delivery_id     INTEGER REFERENCES deliveries (id) ON DELETE SET NULL,
    created_at      INTEGER NOT NULL
);

CREATE INDEX budget_events_lookup ON budget_events (workspace_id, kind, account, created_at);

CREATE TABLE credentials (
    id            INTEGER PRIMARY KEY,
    workspace_id  INTEGER NOT NULL REFERENCES workspaces (id),
    name          TEXT    NOT NULL,
    platform      TEXT    NOT NULL,
    nonce         BLOB    NOT NULL,
    ciphertext    BLOB    NOT NULL,
    created_at    INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL,
    UNIQUE (workspace_id, name)
);
