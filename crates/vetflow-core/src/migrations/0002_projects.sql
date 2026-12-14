-- Every flow belongs to a project, so that several projects can share one
-- store without mixing their runs, cache entries or schedules.

-- Runs from before this version belong to no project and show as such.
ALTER TABLE runs ADD COLUMN project TEXT NOT NULL DEFAULT '';

-- Schedules are rebuilt by the daemon when it starts, so the old rows are
-- dropped instead of being given a project they never had. A schedule that
-- was overdue during the upgrade waits for its next occurrence.
DROP TABLE triggers;
CREATE TABLE triggers (
    project  TEXT NOT NULL,
    flow     TEXT NOT NULL,
    name     TEXT NOT NULL,                 -- the schedule and its parameters
    due_at   INTEGER NOT NULL,              -- unix ms
    PRIMARY KEY (project, flow, name)
);
