CREATE TABLE schema_snapshots (
 id INTEGER PRIMARY KEY,
 source_id TEXT NOT NULL REFERENCES binlog_sources(id),
 schema_name TEXT NOT NULL, table_name TEXT NOT NULL,
 metadata_sha256 TEXT NOT NULL,
 origin TEXT NOT NULL CHECK (origin IN ('live', 'binlog', 'provided')),
 metadata_json TEXT NOT NULL,
 UNIQUE (source_id, schema_name, table_name, metadata_sha256, origin)
);
ALTER TABLE events ADD COLUMN schema_snapshot_id INTEGER REFERENCES schema_snapshots(id);
ALTER TABLE events ADD COLUMN table_id INTEGER;
ALTER TABLE events ADD COLUMN before_key_json TEXT;
ALTER TABLE events ADD COLUMN after_key_json TEXT;
PRAGMA user_version = 2;