-- The store, written whole into every new store file. Its format number is
-- STORE_FORMAT in schema.rs: change this file and raise that number in the
-- same commit. A store of another format is never changed, see schema.rs.

CREATE TABLE runs (
    id          TEXT PRIMARY KEY,           -- ULID
    project     TEXT NOT NULL,
    flow        TEXT NOT NULL,
    params      TEXT NOT NULL,              -- JSON
    created_at  INTEGER NOT NULL,           -- unix ms
    -- The hash of the newest transition, or of this row's own columns before
    -- the first one. See the hash chain in chain.rs.
    head        TEXT NOT NULL
);

-- Content-addressed values: hash is the BLAKE3 of data.
CREATE TABLE blobs (
    hash  TEXT PRIMARY KEY,
    data  BLOB NOT NULL
);

-- Append-only history. The current state of a task (or of the run, when
-- task IS NULL) is its last row; rows are never updated. Each row's hash
-- covers its columns, its verdicts and the hash before it in the run.
CREATE TABLE transitions (
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id   TEXT NOT NULL REFERENCES runs(id),
    task     TEXT,
    attempt  INTEGER NOT NULL DEFAULT 0,
    state    TEXT NOT NULL,
    reason   TEXT,
    actor    TEXT NOT NULL,                 -- scheduler | policy | user:<name>
    output   TEXT REFERENCES blobs(hash),
    at       INTEGER NOT NULL,
    hash     TEXT NOT NULL
);
CREATE INDEX transitions_by_task ON transitions(run_id, task, seq);

-- What each verifier said about each attempt's output, passed or not. The
-- rows of one verification are written with the transition they lead to,
-- and that transition's hash covers them.
CREATE TABLE verdicts (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id     TEXT NOT NULL REFERENCES runs(id),
    transition INTEGER NOT NULL REFERENCES transitions(seq),
    task      TEXT NOT NULL,
    attempt   INTEGER NOT NULL,
    verifier  TEXT NOT NULL,
    passed    INTEGER NOT NULL,             -- 1 or 0
    feedback  TEXT,                         -- why it was rejected
    took_ms   INTEGER NOT NULL,
    at        INTEGER NOT NULL,             -- unix ms
    -- What the model calls behind it used, NULL when it recorded nothing.
    -- The cost is NULL too when the verifier was given no prices.
    input_tokens  INTEGER,
    output_tokens INTEGER,
    cost          REAL
);
CREATE INDEX verdicts_by_task ON verdicts(run_id, task, seq);

-- What task bodies wrote with their log call, line by line, for each
-- attempt. Rows are only ever added.
CREATE TABLE logs (
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id   TEXT NOT NULL REFERENCES runs(id),
    task     TEXT NOT NULL,
    attempt  INTEGER NOT NULL,
    line     TEXT NOT NULL,
    at       INTEGER NOT NULL               -- unix ms
);
CREATE INDEX logs_by_task ON logs(run_id, task, seq);

-- The store's id and its blob-id key, sealed by the master key, which is
-- kept outside the store (keys.rs). One row, written when the store first
-- needs a key.
CREATE TABLE store_keys (
    id        INTEGER PRIMARY KEY CHECK (id = 1),
    store_id  TEXT NOT NULL,
    id_key    BLOB NOT NULL
);

-- The data key of each run, sealed by the master key. Deleting a row makes
-- that run's content unreadable for good.
CREATE TABLE run_keys (
    run_id  TEXT PRIMARY KEY REFERENCES runs(id),
    key     BLOB NOT NULL
);

CREATE TABLE cache (
    key     TEXT PRIMARY KEY,
    output  TEXT NOT NULL REFERENCES blobs(hash),
    at      INTEGER NOT NULL
);

-- Requests such as pause, cancel or approve, applied by the process running
-- the run.
CREATE TABLE controls (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id        TEXT NOT NULL REFERENCES runs(id),
    action        TEXT NOT NULL,
    task          TEXT,
    actor         TEXT NOT NULL,
    reason        TEXT,                     -- why a person rejected an output
    requested_at  INTEGER NOT NULL,
    applied_at    INTEGER
);
CREATE INDEX controls_pending ON controls(run_id) WHERE applied_at IS NULL;

-- Runs that have not finished, with the process executing each one. The row
-- appears with the run and is deleted when the run ends.
CREATE TABLE active_runs (
    run_id       TEXT PRIMARY KEY REFERENCES runs(id),
    owner        TEXT,                      -- NULL while nobody executes it
    lease_until  INTEGER NOT NULL DEFAULT 0 -- unix ms, free once it has passed
);

-- When each schedule of a flow fires next. Starting a run and moving due_at
-- forward happen in one transaction, so an occurrence starts one run at most.
CREATE TABLE triggers (
    project  TEXT NOT NULL,
    flow     TEXT NOT NULL,
    name     TEXT NOT NULL,                 -- the schedule and its parameters
    due_at   INTEGER NOT NULL,              -- unix ms
    PRIMARY KEY (project, flow, name)
);

-- Projects registered with `vetflow register`, so that one supervisor per
-- machine can start the process of each of them in its own folder.
CREATE TABLE registered_projects (
    name           TEXT PRIMARY KEY,
    folder         TEXT NOT NULL,           -- absolute path
    command        TEXT NOT NULL,           -- JSON array of the program and its arguments
    registered_at  INTEGER NOT NULL         -- unix ms
);

-- The supervisor that starts registered projects. There is one row at most,
-- whoever holds its lease is the supervisor, and a second one waits until
-- the lease lapses.
CREATE TABLE supervisor (
    id           INTEGER PRIMARY KEY CHECK (id = 1),
    owner        TEXT NOT NULL,
    lease_until  INTEGER NOT NULL           -- unix ms
);

-- What the supervisor last saw of each project's process. Only meaningful
-- while the supervisor lease is alive.
CREATE TABLE project_processes (
    project  TEXT PRIMARY KEY,
    state    TEXT NOT NULL,                 -- running | restarting
    pid      INTEGER,
    since    INTEGER NOT NULL,              -- unix ms
    detail   TEXT                           -- why it is restarting
);
