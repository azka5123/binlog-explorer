CREATE TABLE binlog_sources (id TEXT PRIMARY KEY NOT NULL, label TEXT NOT NULL);
CREATE TABLE binlog_files (
 id INTEGER PRIMARY KEY,
 source_id TEXT NOT NULL REFERENCES binlog_sources(id),
 file_name TEXT NOT NULL, file_prefix TEXT NOT NULL,
 file_sequence INTEGER NOT NULL CHECK (file_sequence >= 0),
 header_sha256 TEXT, observed_size INTEGER CHECK (observed_size >= 4),
 next_pos INTEGER CHECK (next_pos >= 4), prefix_sha256 TEXT,
 event_count INTEGER NOT NULL DEFAULT 0 CHECK (event_count >= 0), last_scanned_at TEXT,
 UNIQUE (source_id, file_name), UNIQUE (source_id, file_prefix, file_sequence),
 CHECK (next_pos IS NULL OR observed_size IS NULL OR next_pos <= observed_size),
 CHECK ((next_pos IS NULL AND prefix_sha256 IS NULL) OR (next_pos IS NOT NULL AND prefix_sha256 IS NOT NULL))
);
ALTER TABLE events ADD COLUMN file_id INTEGER REFERENCES binlog_files(id);
ALTER TABLE events ADD COLUMN event_start_pos INTEGER CHECK (event_start_pos >= 4);
ALTER TABLE events ADD COLUMN row_index INTEGER CHECK (row_index >= 0);
ALTER TABLE events ADD COLUMN row_encoding_version INTEGER NOT NULL DEFAULT 1;
ALTER TABLE events ADD COLUMN metadata_status TEXT NOT NULL DEFAULT 'legacy' CHECK (metadata_status IN ('legacy', 'ordered', 'verified'));
CREATE UNIQUE INDEX idx_events_source_position ON events (file_id, event_start_pos, row_index)
 WHERE file_id IS NOT NULL AND event_start_pos IS NOT NULL AND row_index IS NOT NULL;
CREATE INDEX idx_binlog_files_order ON binlog_files (source_id, file_prefix, file_sequence);
PRAGMA user_version = 1;