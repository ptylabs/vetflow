-- The store, written whole into every new store file. Its format number is
-- STORE_FORMAT in schema.rs: change this file and raise that number in the
-- same commit. A store of another format is never changed, see schema.rs.

CREATE TABLE runs (
    id          TEXT PRIMARY KEY,           -- ULID
    project     TEXT NOT NULL,
    flow        TEXT NOT NULL,
    params      BLOB NOT NULL,              -- JSON, sealed with the run's key
    created_at  INTEGER NOT NULL,           -- unix ms
    -- For a replay, the run whose answers it takes, which may be deleted since,
    -- the task it starts from, NULL for all, and whether it may make new calls.
    replay_of   TEXT,
    replay_from TEXT,
    replay_live INTEGER NOT NULL DEFAULT 0,
    -- The hash of the newest transition, or of this row's own columns before
    -- the first one. See the hash chain in chain.rs.
    head        TEXT NOT NULL,
    -- Who ended the run, their public key, and their signature of the head it
    -- had then. See sign.rs.
    signer      TEXT,
    signature   TEXT,
    -- For a run that was pulled from another machine, the public key of who packed it
    -- there and when it arrived, in unix ms. It is here to be read and replayed, and
    -- nothing counts it as a run of this store. See pack.rs.
    pulled_from TEXT,
    pulled_at   INTEGER
);

-- Who took a copy of a run to another machine.
CREATE TABLE run_copies (
    seq     INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id  TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    actor   TEXT NOT NULL,
    key     TEXT NOT NULL,                  -- the only public key that can read it
    at      INTEGER NOT NULL                -- unix ms
);
CREATE INDEX copies_by_run ON run_copies(run_id);

-- The outputs of each run, sealed with its data key. hash is the BLAKE3 of
-- the JSON keyed with the store's blob-id key, so it names a value without
-- telling another store holding the same value. A run keeps its own copy,
-- so forgetting one run's key never takes another run's output with it.
CREATE TABLE blobs (
    run_id  TEXT NOT NULL REFERENCES runs(id),
    hash    TEXT NOT NULL,
    data    BLOB NOT NULL,
    PRIMARY KEY (run_id, hash)
);

-- Requests such as pause, cancel or approve, applied by the process running
-- the run.
CREATE TABLE controls (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id        TEXT NOT NULL REFERENCES runs(id),
    action        TEXT NOT NULL,
    task          TEXT,
    output        TEXT,                     -- what a person approved or rejected
    actor         TEXT NOT NULL,
    reason        BLOB,                     -- why a person rejected an output, sealed
    reason_id     TEXT,                     -- a keyed hash of it, which is what is signed
    requested_at  INTEGER NOT NULL,
    signer        TEXT NOT NULL,            -- the public key of who asked
    signature     TEXT NOT NULL,            -- of everything above, see sign.rs
    applied_at    INTEGER
);
CREATE INDEX controls_pending ON controls(run_id) WHERE applied_at IS NULL;

-- Append-only history. The current state of a task (or of the run, when
-- task IS NULL) is its last row; rows are never updated. Each row's hash
-- covers its columns, its verdicts, the request it comes from, the steps stored
-- since the one before it and the hash before it in the run.
CREATE TABLE transitions (
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id   TEXT NOT NULL REFERENCES runs(id),
    task     TEXT,
    attempt  INTEGER NOT NULL DEFAULT 0,
    state    TEXT NOT NULL,
    reason   BLOB,                          -- text, sealed with the run's key
    actor    TEXT NOT NULL,                 -- scheduler | policy | user:<name>
    request  INTEGER REFERENCES controls(id), -- what a person asked for that led to it
    output   TEXT,
    -- The labels of the data the task handles, or of its output once that
    -- counts, as a JSON array. NULL when it has none.
    labels   TEXT,
    at       INTEGER NOT NULL,
    hash     TEXT NOT NULL,
    FOREIGN KEY (run_id, output) REFERENCES blobs(run_id, hash)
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
    feedback  BLOB,                         -- why it was rejected, sealed
    took_ms   INTEGER NOT NULL,
    at        INTEGER NOT NULL              -- unix ms
);
CREATE INDEX verdicts_by_task ON verdicts(run_id, task, seq);

-- The calls to the outside world that each attempt and its verifiers made with
-- a step, and what they answered. The name of a verifier's is
-- `<verifier>/<step>`. A later attempt that makes the same call takes the answer
-- from here. A step is stored in the middle of an attempt, so the hash that
-- covers it is the one of the run's next transition, noted here with it.
CREATE TABLE steps (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id     TEXT NOT NULL REFERENCES runs(id),
    transition INTEGER REFERENCES transitions(seq), -- NULL until there is one
    task       TEXT NOT NULL,
    attempt    INTEGER NOT NULL,
    name       TEXT NOT NULL,
    nth        INTEGER NOT NULL,            -- among the task's equal calls, from 1
    request    BLOB NOT NULL,               -- JSON, sealed with the run's key
    answer     BLOB,                        -- JSON, sealed, NULL when it failed
    error      BLOB,                        -- why it failed, sealed
    started_at INTEGER NOT NULL,            -- unix ms
    took_ms    INTEGER NOT NULL,
    -- What the call used, NULL when it recorded nothing.
    input_tokens  INTEGER,
    output_tokens INTEGER,
    cost          REAL
);
CREATE INDEX steps_by_task ON steps(run_id, task, seq);
CREATE INDEX steps_uncovered ON steps(run_id) WHERE transition IS NULL;

-- What each task, or the whole run when task IS NULL, may use at most, as
-- the flow declared it the last time a process took the run. Whatever has no
-- limit is NULL. What was used comes from steps and transitions.
CREATE TABLE budgets (
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id   TEXT NOT NULL REFERENCES runs(id),
    task     TEXT,
    is_flow  INTEGER NOT NULL,              -- 1 when it covers several tasks
    tokens   INTEGER,
    cost     REAL,
    time_ms  INTEGER,
    steps    INTEGER
);
CREATE INDEX budgets_by_run ON budgets(run_id);

-- Which tasks each task comes after, as the flow declared it the last time a
-- process took the run. Instances of mapped and spawned tasks are not here.
CREATE TABLE dependencies (
    run_id   TEXT NOT NULL REFERENCES runs(id),
    task     TEXT NOT NULL,
    after    TEXT NOT NULL,
    PRIMARY KEY (run_id, task, after)
) WITHOUT ROWID;

-- What task bodies wrote with their log call, line by line, for each
-- attempt. Rows are only ever added.
CREATE TABLE logs (
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id   TEXT NOT NULL REFERENCES runs(id),
    task     TEXT NOT NULL,
    attempt  INTEGER NOT NULL,
    line     BLOB NOT NULL,                 -- sealed with the run's key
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

-- The newest copy of each cached output, in the run that last made or used
-- it. A hit copies it into the run that reuses it and points here.
CREATE TABLE cache (
    key     TEXT PRIMARY KEY,
    run_id  TEXT NOT NULL,
    output  TEXT NOT NULL,
    at      INTEGER NOT NULL,
    FOREIGN KEY (run_id, output) REFERENCES blobs(run_id, hash)
);

-- Runs that have not finished, with the process executing each one. The row
-- appears with the run and is deleted when the run ends.
CREATE TABLE active_runs (
    run_id       TEXT PRIMARY KEY REFERENCES runs(id),
    owner        TEXT,                      -- NULL while nobody executes it
    lease_until  INTEGER NOT NULL DEFAULT 0, -- unix ms, free once it has passed
    trigger      TEXT                       -- the name of the trigger that started it
);

-- The slots of each pool that running tasks, and the calls inside them, have. One
-- counts while the lease of its run lasts, so those of a process that died are
-- free again.
CREATE TABLE pool_slots (
    pool    TEXT NOT NULL,
    run_id  TEXT NOT NULL REFERENCES active_runs(run_id) ON DELETE CASCADE,
    task    TEXT NOT NULL,
    turn    INTEGER NOT NULL,               -- 0 for the task, and from 1 for its calls
    PRIMARY KEY (run_id, task, turn)
);
CREATE INDEX pool_slots_by_pool ON pool_slots(pool);

-- When tasks started in each pool that limits how often they do, for as long as
-- that counts.
CREATE TABLE pool_starts (
    pool  TEXT NOT NULL,
    at    INTEGER NOT NULL                  -- unix ms
);
CREATE INDEX pool_starts_by_pool ON pool_starts(pool, at);

-- The runs with a task that waits for a slot, in the order they get one. A run
-- keeps saying that it waits, and loses its turn when it no longer does.
CREATE TABLE pool_waits (
    pool     TEXT NOT NULL,
    run_id   TEXT NOT NULL REFERENCES active_runs(run_id) ON DELETE CASCADE,
    task     TEXT NOT NULL,                 -- the first of its tasks that waits
    since    INTEGER NOT NULL,              -- unix ms
    seen_at  INTEGER NOT NULL,              -- unix ms
    PRIMARY KEY (pool, run_id)
);

-- When each schedule of a flow fires next. Starting a run and moving due_at
-- forward happen in one transaction, so an occurrence starts one run at most.
-- A schedule that ended keeps its row, so that a restart does not begin it again.
CREATE TABLE triggers (
    project    TEXT NOT NULL,
    flow       TEXT NOT NULL,
    name       TEXT NOT NULL,               -- the schedule, and a keyed hash of its params
    title      TEXT NOT NULL,               -- the schedule as people read it
    due_at     INTEGER,                     -- unix ms, NULL once it ended or while it waits for runs
    started    INTEGER NOT NULL DEFAULT 0,  -- runs it has started
    succeeded  INTEGER NOT NULL DEFAULT 0,  -- how many of them succeeded
    skipped    INTEGER NOT NULL DEFAULT 0,  -- times it started none, as a run was still going
    skipped_at  INTEGER,                    -- unix ms, the last one
    skipped_for TEXT,                       -- the run that was going then
    wanted     INTEGER,                     -- it ends once so many succeeded
    ended_at   INTEGER,                     -- unix ms, NULL while it goes on
    ended_why  TEXT,
    -- For one that waits for runs of a flow to end, the last transition it has
    -- looked at, and the ids of those that count so far, as a JSON array.
    seen       INTEGER NOT NULL DEFAULT 0,
    seen_event INTEGER NOT NULL DEFAULT 0,  -- for one that events start, the last it received
    after_runs TEXT NOT NULL DEFAULT '[]',
    PRIMARY KEY (project, flow, name)
);

-- The flows that have to succeed every so often, which a daemon writes. The time counts
-- from `since`, which is when one last succeeded or when a daemon first had it.
CREATE TABLE expected_flows (
    project   TEXT NOT NULL,
    flow      TEXT NOT NULL,
    every_ms  INTEGER NOT NULL,
    since     INTEGER NOT NULL,             -- unix ms
    seen      INTEGER NOT NULL,             -- transitions up to this one were looked at
    is_late   INTEGER NOT NULL DEFAULT 0,   -- 1 once it was told that it is
    PRIMARY KEY (project, flow)
);

-- The runs that were told to take longer than their flow says. A row goes away once it
-- was told that the run ended.
CREATE TABLE slow_runs (
    run_id      TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
    since       INTEGER NOT NULL,           -- unix ms, when the run began
    at_most_ms  INTEGER NOT NULL
);

-- What was sent with `vetflow event`, kept until it is pruned so that every flow
-- receives it, also one whose daemon was not running.
CREATE TABLE events (
    seq      INTEGER PRIMARY KEY AUTOINCREMENT,
    project  TEXT NOT NULL,
    name     TEXT NOT NULL,
    key      TEXT,                          -- a keyed hash of what it is about, if it says
    data     BLOB NOT NULL,                 -- JSON, sealed with a key made from id_key
    actor    TEXT NOT NULL,
    at       INTEGER NOT NULL               -- unix ms
);
CREATE INDEX events_by_name ON events(project, name, seq);

-- The runs that each event started or that received it while they waited.
CREATE TABLE event_runs (
    event   INTEGER NOT NULL REFERENCES events(seq) ON DELETE CASCADE,
    run_id  TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    PRIMARY KEY (event, run_id)
);
CREATE INDEX event_runs_by_run ON event_runs(run_id);

-- The tasks that wait for an event. A row stays while its task needs what came of
-- it, so that a process that takes over the run goes on from there.
CREATE TABLE event_waits (
    run_id  TEXT NOT NULL REFERENCES active_runs(run_id) ON DELETE CASCADE,
    task    TEXT NOT NULL,
    name    TEXT NOT NULL,                  -- of the event
    key     TEXT,                           -- NULL for any
    since   INTEGER NOT NULL,               -- unix ms, those sent earlier do not count
    until   INTEGER,                        -- unix ms, NULL to wait for ever
    event   INTEGER REFERENCES events(seq) ON DELETE SET NULL,
    over    INTEGER NOT NULL DEFAULT 0,     -- 1 once it came, or the time passed
    PRIMARY KEY (run_id, task)
);

-- The tasks that ask from time to time whether something is ready. A row stays until
-- the task has its answer or fails, also between its attempts.
CREATE TABLE asks (
    run_id      TEXT NOT NULL REFERENCES active_runs(run_id) ON DELETE CASCADE,
    task        TEXT NOT NULL,
    since       INTEGER NOT NULL,           -- unix ms, when it first asked
    next_at     INTEGER NOT NULL,           -- unix ms
    until       INTEGER,                    -- unix ms, NULL to wait for ever
    unanswered  INTEGER NOT NULL,           -- questions since the last one that ended
    PRIMARY KEY (run_id, task)
);

-- The files that a trigger is done with, for one that starts runs when files
-- change. Another mark for the same file means that it changed.
CREATE TABLE seen_files (
    project  TEXT NOT NULL,
    flow     TEXT NOT NULL,
    trigger  TEXT NOT NULL,
    mark     TEXT NOT NULL,                 -- a keyed hash of its path, size and time of change
    PRIMARY KEY (project, flow, trigger, mark),
    FOREIGN KEY (project, flow, trigger) REFERENCES triggers(project, flow, name) ON DELETE CASCADE
) WITHOUT ROWID;

-- The flows that each running daemon has, so that a run asked for by hand is
-- refused when nobody would execute it. A daemon renews its rows and deletes
-- them when it stops, and those of one that died lapse.
CREATE TABLE served_flows (
    project      TEXT NOT NULL,
    flow         TEXT NOT NULL,
    owner        TEXT NOT NULL,             -- the daemon
    lease_until  INTEGER NOT NULL,          -- unix ms
    PRIMARY KEY (project, flow, owner)
);

-- The machines that have connected to each daemon to run tasks for it. What one is
-- running is in the transitions, by the actor `worker:<name>`.
CREATE TABLE workers (
    name     TEXT NOT NULL,
    address  TEXT NOT NULL,                 -- where the daemon waits for workers
    takes    TEXT NOT NULL,                 -- the names of the tasks it takes, a JSON array
    slots    INTEGER NOT NULL,              -- tasks it can run at once, 0 when it is gone
    seen_at  INTEGER NOT NULL,              -- unix ms, when the daemon last had it
    lease_until INTEGER NOT NULL,           -- unix ms, a daemon that died says nothing more
    PRIMARY KEY (name, address)
);

-- The workers that get no more tasks, because someone wants to turn them off.
CREATE TABLE retired_workers (
    name   TEXT PRIMARY KEY,
    actor  TEXT NOT NULL,
    at     INTEGER NOT NULL                 -- unix ms
);

-- The tasks that are ready and have no worker that can run them.
CREATE TABLE worker_waits (
    run_id  TEXT NOT NULL REFERENCES active_runs(run_id) ON DELETE CASCADE,
    task    TEXT NOT NULL,
    needs   TEXT NOT NULL,                  -- the worker it waits for, in words
    since   INTEGER NOT NULL,               -- unix ms
    PRIMARY KEY (run_id, task)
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
