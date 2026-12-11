CREATE TABLE source_transactions (
    id TEXT PRIMARY KEY NOT NULL,
    source_id TEXT NOT NULL REFERENCES binlog_sources(id),
    start_file_id INTEGER NOT NULL REFERENCES binlog_files(id),
    start_pos INTEGER NOT NULL CHECK (start_pos >= 4),
    end_file_id INTEGER REFERENCES binlog_files(id),
    end_pos INTEGER CHECK (end_pos >= 4),
    gtid TEXT,
    xid TEXT,
    status TEXT NOT NULL CHECK (status IN ('unknown','open','committed','rolled_back','incomplete')),
    begin_known INTEGER NOT NULL CHECK (begin_known IN (0,1)),
    row_count INTEGER NOT NULL CHECK (row_count >= 0),
    unsupported TEXT CHECK (unsupported IN ('ddl','statement','xa','compressed')),
    started_at TEXT,
    ended_at TEXT,
    UNIQUE (source_id, start_file_id, start_pos),
    CHECK ((end_file_id IS NULL) = (end_pos IS NULL)),
    CHECK (status != 'committed' OR (begin_known = 1 AND end_pos IS NOT NULL))
);

CREATE TABLE event_transactions (
    event_id INTEGER PRIMARY KEY REFERENCES events(id) ON DELETE CASCADE,
    transaction_id TEXT NOT NULL REFERENCES source_transactions(id),
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    UNIQUE (transaction_id, ordinal)
);

CREATE TABLE transaction_file_checkpoints (
    file_id INTEGER PRIMARY KEY REFERENCES binlog_files(id) ON DELETE CASCADE,
    next_pos INTEGER NOT NULL CHECK (next_pos >= 4),
    previous_file_id INTEGER REFERENCES binlog_files(id),
    previous_state_sha256 TEXT,
    state_json TEXT NOT NULL,
    state_sha256 TEXT NOT NULL,
    parser_version INTEGER NOT NULL CHECK (parser_version = 1)
);

PRAGMA user_version = 3;
