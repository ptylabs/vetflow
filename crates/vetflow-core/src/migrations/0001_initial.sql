-- The store as vetflow 0.0.0 created it, before stores carried a version.
-- Every statement checks IF NOT EXISTS, so applying it to a 0.0.0 store
-- changes nothing. Never edit this file, add a new migration instead.

CREATE TABLE IF NOT EXISTS runs (
    id          TEXT PRIMARY KEY,           -- ULID
    flow        TEXT NOT NULL,
    params      TEXT NOT NULL,              -- JSON
    created_at  INTEGER NOT NULL            -- unix ms
);

-- Content-addressed values: hash is the BLAKE3 of data.
CREATE TABLE IF NOT EXISTS blobs (
    hash  TEXT PRIMARY KEY,
    data  BLOB NOT NULL
);

-- Append-only history. The current state of a task (or of the run, when
-- task IS NULL) is its last row; rows are never updated.
CREATE TABLE IF NOT EXISTS transitions (
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id   TEXT NOT NULL REFERENCES runs(id),
    task     TEXT,
    attempt  INTEGER NOT NULL DEFAULT 0,
    state    TEXT NOT NULL,
    reason   TEXT,
    actor    TEXT NOT NULL,                 -- scheduler | policy | user:<name>
    output   TEXT REFERENCES blobs(hash),
    at       INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS transitions_by_task ON transitions(run_id, task, seq);

CREATE TABLE IF NOT EXISTS cache (
    key     TEXT PRIMARY KEY,
    output  TEXT NOT NULL REFERENCES blobs(hash),
    at      INTEGER NOT NULL
);

-- Pause, resume and cancel requests, applied by the process running the run.
CREATE TABLE IF NOT EXISTS controls (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id        TEXT NOT NULL REFERENCES runs(id),
    action        TEXT NOT NULL,
    task          TEXT,
    actor         TEXT NOT NULL,
    requested_at  INTEGER NOT NULL,
    applied_at    INTEGER
);
CREATE INDEX IF NOT EXISTS controls_pending ON controls(run_id) WHERE applied_at IS NULL;

-- Runs that have not finished, with the process executing each one. The row
-- appears with the run and is deleted when the run ends.
CREATE TABLE IF NOT EXISTS active_runs (
    run_id       TEXT PRIMARY KEY REFERENCES runs(id),
    owner        TEXT,                      -- NULL while nobody executes it
    lease_until  INTEGER NOT NULL DEFAULT 0 -- unix ms, free once it has passed
);

-- When each schedule of a flow fires next. Starting a run and moving due_at
-- forward happen in one transaction, so an occurrence starts one run at most.
CREATE TABLE IF NOT EXISTS triggers (
    flow    TEXT NOT NULL,
    name    TEXT NOT NULL,                  -- the schedule and its parameters
    due_at  INTEGER NOT NULL,               -- unix ms
    PRIMARY KEY (flow, name)
);
