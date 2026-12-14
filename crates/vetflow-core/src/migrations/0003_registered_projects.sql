-- Projects registered with `vetflow register`, so that one supervisor per
-- machine can start the process of each of them in its own folder.
CREATE TABLE registered_projects (
    name           TEXT PRIMARY KEY,
    folder         TEXT NOT NULL,           -- absolute path
    command        TEXT NOT NULL,           -- JSON array: program and arguments
    registered_at  INTEGER NOT NULL         -- unix ms
);
