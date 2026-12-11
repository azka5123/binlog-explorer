CREATE TABLE events (
 id INTEGER PRIMARY KEY AUTOINCREMENT, file TEXT NOT NULL, pos INTEGER NOT NULL,
 timestamp DATETIME NOT NULL, action TEXT NOT NULL, schema_name TEXT NOT NULL,
 table_name TEXT NOT NULL, before_json TEXT, after_json TEXT, pk_value TEXT
);
CREATE TABLE scanned_files (file TEXT PRIMARY KEY, scanned_at DATETIME NOT NULL, event_count INTEGER NOT NULL);
CREATE INDEX idx_events_table ON events (schema_name, table_name);
CREATE INDEX idx_events_timestamp ON events (timestamp);
CREATE INDEX idx_events_action ON events (action);