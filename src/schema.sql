CREATE TABLE IF NOT EXISTS objects (
    key         TEXT PRIMARY KEY,
    size        INTEGER NOT NULL,
    last_access INTEGER NOT NULL
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS objects_lru ON objects (last_access, key);
