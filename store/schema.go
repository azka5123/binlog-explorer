package store

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

const SchemaVersion = 3
const legacySchema = `
CREATE TABLE events (
 id INTEGER PRIMARY KEY AUTOINCREMENT, file TEXT NOT NULL, pos INTEGER NOT NULL,
 timestamp DATETIME NOT NULL, action TEXT NOT NULL, schema_name TEXT NOT NULL,
 table_name TEXT NOT NULL, before_json TEXT, after_json TEXT, pk_value TEXT
);
CREATE TABLE scanned_files (file TEXT PRIMARY KEY, scanned_at DATETIME NOT NULL, event_count INTEGER NOT NULL);
CREATE INDEX idx_events_table ON events (schema_name, table_name);
CREATE INDEX idx_events_timestamp ON events (timestamp);
CREATE INDEX idx_events_action ON events (action);`
const migrationV1 = `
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
PRAGMA user_version = 1;`

const migrationV2 = `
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
PRAGMA user_version = 2;`

const migrationV3 = `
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
`

func (s *Store) openSchema() error {
	if err := s.db.QueryRow("PRAGMA user_version").Scan(&s.version); err != nil {
		return err
	}
	if s.version < 0 || s.version > SchemaVersion {
		return fmt.Errorf("unsupported index schema version %d (supported: 0–%d)", s.version, SchemaVersion)
	}
	var count int
	if err := s.db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'").Scan(&count); err != nil {
		return err
	}
	if count == 0 && s.version == 0 {
		tx, err := s.db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := tx.Exec(legacySchema + migrationV1 + migrationV2 + migrationV3); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		s.version = SchemaVersion
	}
	return validateSchema(s.db, s.version)
}

type schemaReader interface {
	Query(string, ...any) (*sql.Rows, error)
}

func validateSchema(db schemaReader, version int) error {
	expected := map[string][]string{
		"events":        {"id", "file", "pos", "timestamp", "action", "schema_name", "table_name", "before_json", "after_json", "pk_value"},
		"scanned_files": {"file", "scanned_at", "event_count"},
	}
	if version >= 1 {
		expected["events"] = append(expected["events"], "file_id", "event_start_pos", "row_index", "row_encoding_version", "metadata_status")
		expected["binlog_sources"] = []string{"id", "label"}
		expected["binlog_files"] = []string{"id", "source_id", "file_name", "file_prefix", "file_sequence", "header_sha256", "observed_size", "next_pos", "prefix_sha256", "event_count", "last_scanned_at"}
	} else {
		rows, err := db.Query("SELECT name FROM sqlite_master WHERE name IN ('binlog_sources', 'binlog_files')")
		if err != nil {
			return err
		}
		exists := rows.Next()
		rows.Close()
		if exists {
			return fmt.Errorf("unrecognized index: v1 tables exist without schema version")
		}
	}
	if version >= 2 {
		expected["events"] = append(expected["events"], "schema_snapshot_id", "table_id", "before_key_json", "after_key_json")
		expected["schema_snapshots"] = []string{"id", "source_id", "schema_name", "table_name", "metadata_sha256", "origin", "metadata_json"}
	} else {
		rows, err := db.Query("SELECT name FROM sqlite_master WHERE name = 'schema_snapshots'")
		if err != nil {
			return err
		}
		exists := rows.Next()
		rows.Close()
		if exists {
			return fmt.Errorf("unrecognized index: snapshot table exists before v2")
		}
	}

	if version >= 3 {
		expected["source_transactions"] = []string{"id", "source_id", "start_file_id", "start_pos", "end_file_id", "end_pos", "gtid", "xid", "status", "begin_known", "row_count", "unsupported", "started_at", "ended_at"}
		expected["event_transactions"] = []string{"event_id", "transaction_id", "ordinal"}
		expected["transaction_file_checkpoints"] = []string{"file_id", "next_pos", "previous_file_id", "previous_state_sha256", "state_json", "state_sha256", "parser_version"}
	} else {
		rows, err := db.Query("SELECT name FROM sqlite_master WHERE name IN ('source_transactions', 'event_transactions', 'transaction_file_checkpoints')")
		if err != nil {
			return err
		}
		exists := rows.Next()
		rows.Close()
		if exists {
			return fmt.Errorf("unrecognized index: transaction tables exist before v3")
		}
	}
	for table, columns := range expected {
		rows, err := db.Query("PRAGMA table_info(" + table + ")")
		if err != nil {
			return err
		}
		found := map[string]bool{}
		for rows.Next() {
			var cid, notNull, pk int
			var name, typ string
			var defaultValue any
			if err := rows.Scan(&cid, &name, &typ, &notNull, &defaultValue, &pk); err != nil {
				rows.Close()
				return err
			}
			expectedType := "TEXT"
			switch name {
			case "id":
				if table != "binlog_sources" && table != "source_transactions" {
					expectedType = "INTEGER"
				}
			case "start_file_id", "start_pos", "end_file_id", "end_pos", "begin_known", "row_count", "event_id", "ordinal", "previous_file_id", "parser_version", "schema_snapshot_id", "table_id", "pos", "event_count", "file_id", "event_start_pos", "row_index", "row_encoding_version", "file_sequence", "observed_size", "next_pos":
				expectedType = "INTEGER"
			case "timestamp", "scanned_at":
				expectedType = "DATETIME"
			}
			expectedPK := 0
			if (name == "id" && table != "scanned_files") || (table == "event_transactions" && name == "event_id") || (table == "transaction_file_checkpoints" && name == "file_id") || (table == "scanned_files" && name == "file") {
				expectedPK = 1
			}
			if strings.ToUpper(typ) != expectedType || pk != expectedPK {
				rows.Close()
				return fmt.Errorf("unrecognized index schema: invalid type/key for %s.%s", table, name)
			}
			found[name] = true
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if len(found) != len(columns) {
			return fmt.Errorf("unrecognized index schema: unexpected columns in %s", table)
		}
		for _, name := range columns {
			if !found[name] {
				return fmt.Errorf("unrecognized index schema: missing %s.%s", table, name)
			}
		}
	}
	if version >= 1 {
		rows, err := db.Query("SELECT name FROM sqlite_master WHERE type = 'index' AND name IN ('idx_events_source_position', 'idx_binlog_files_order')")
		if err != nil {
			return err
		}
		count := 0
		for rows.Next() {
			count++
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return err
		}
		if count != 2 {
			return fmt.Errorf("unrecognized v1 index: required ordering indexes are missing")
		}
	}
	return nil
}

func checkIntegrity(db schemaReader) error {
	rows, err := db.Query("PRAGMA integrity_check")
	if err != nil {
		return err
	}
	for rows.Next() {
		var result string
		if err := rows.Scan(&result); err != nil {
			rows.Close()
			return err
		}
		if result != "ok" {
			rows.Close()
			return fmt.Errorf("sqlite integrity check: %s", result)
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	rows, err = db.Query("PRAGMA foreign_key_check")
	if err != nil {
		return err
	}
	defer rows.Close()
	if rows.Next() {
		return fmt.Errorf("sqlite foreign key check failed")
	}
	return rows.Err()
}

// Migrate explicitly upgrades a legacy index; VACUUM INTO includes committed WAL data.
func (s *Store) Migrate(backupPath string) error {
	if s.version == SchemaVersion {
		return nil
	}
	if backupPath == "" {
		return fmt.Errorf("backup path is required for migration")
	}
	if err := checkIntegrity(s.db); err != nil {
		return err
	}
	backupPath, err := filepath.Abs(backupPath)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(backupPath); !os.IsNotExist(err) {
		return fmt.Errorf("backup path must not exist: %s", backupPath)
	}
	if _, err := s.db.Exec("VACUUM INTO ?", backupPath); err != nil {
		return fmt.Errorf("backup before migration: %w", err)
	}
	uri := (&url.URL{Scheme: "file", Path: backupPath, RawQuery: "mode=ro"}).String()
	backup, err := sql.Open("sqlite", uri)
	if err != nil {
		return err
	}
	err = checkIntegrity(backup)
	if err == nil {
		err = validateSchema(backup, s.version)
	}
	backup.Close()
	if err != nil {
		return fmt.Errorf("validate migration backup: %w", err)
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	ddl := migrationV3
	if s.version < 2 {
		ddl = migrationV2 + ddl
	}
	if s.version < 1 {
		ddl = migrationV1 + ddl
	}
	if _, err := tx.Exec(ddl); err != nil {
		return fmt.Errorf("migrate index (backup retained at %s): %w", backupPath, err)
	}
	if err := validateSchema(tx, SchemaVersion); err != nil {
		return err
	}
	if err := checkIntegrity(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.version = SchemaVersion
	return nil
}
