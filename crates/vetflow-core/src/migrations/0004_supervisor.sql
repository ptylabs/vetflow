-- The supervisor that starts registered projects. One row at most: whoever
-- holds the lease is the supervisor, and a second one waits until it lapses.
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
