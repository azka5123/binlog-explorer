package store

import (
	"binlog-explorer/metadata"
	"binlog-explorer/rowdata"
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

type Event struct {
	ID                 int64
	File               string
	Pos                uint32 // Header.LogPos: end position, retained for legacy readers.
	Timestamp          time.Time
	Action             string
	SchemaName         string
	TableName          string
	BeforeJSON         string
	AfterJSON          string
	PKValue            string
	FileID             int64
	SourceID           string
	FilePrefix         string
	FileSequence       int64
	EventStartPos      int64
	RowIndex           int64
	RowEncodingVersion int
	MetadataStatus     string
	SchemaSnapshotID   int64
	TableID            uint64
	BeforeKeyJSON      string
	AfterKeyJSON       string
	Snapshot           *metadata.Snapshot
	SnapshotOrigin     string
	TransactionID      string
	TransactionOrdinal int64
}

// Statement keeps preview/export/execute associated with the original event.
type Statement struct {
	Event Event
	SQL   string
}

type Store struct {
	db             *sql.DB
	version        int
	cursorIdentity string
}

func New(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	identity, _ := filepath.Abs(path)
	s := &Store{db: db, cursorIdentity: fmt.Sprintf("%x", sha256.Sum256([]byte(identity)))}
	if _, err = db.Exec("PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 10000; PRAGMA temp_store = FILE"); err == nil {
		err = s.openSchema()
	}
	if err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }
func (s *Store) Version() int { return s.version }
func (s *Store) RequireV1() error {
	if s.version < 1 {
		return fmt.Errorf("legacy index: run 'binlog-explorer migrate' with this --index, then rescan binlogs into a new index to obtain source and row ordering metadata")
	}
	return nil
}

func (s *Store) RequireCurrent() error {
	if s.version != SchemaVersion {
		return fmt.Errorf("index schema v%d: run 'binlog-explorer migrate' with this --index and a new --backup path before scanning/writing metadata/transactions v3", s.version)
	}
	return nil
}

func (s *Store) InsertEvent(e Event) error { return s.InsertBatch([]Event{e}) }
func (s *Store) InsertBatch(events []Event) error {
	if err := s.RequireCurrent(); err != nil {
		return err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := insertEvents(tx, events); err != nil {
		return err
	}
	return tx.Commit()
}

func insertEvents(tx *sql.Tx, events []Event) error {
	stmt, err := tx.Prepare(`INSERT INTO events
		(file, pos, timestamp, action, schema_name, table_name, before_json, after_json, pk_value,
		 file_id, event_start_pos, row_index, row_encoding_version, metadata_status, schema_snapshot_id, table_id, before_key_json, after_key_json)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	type fileIdentity struct{ name, source string }
	files := map[int64]fileIdentity{}
	snapshots := snapshotBatchCache{ids: make(map[snapshotIdentity]int64)}
	for _, e := range events {
		if e.FileID <= 0 || e.EventStartPos < 4 || e.RowIndex < 0 || (e.MetadataStatus != "ordered" && e.MetadataStatus != "verified") || (e.RowEncodingVersion != 1 && e.RowEncodingVersion != rowdata.CurrentVersion) {
			return fmt.Errorf("event %d: missing ordering metadata or unsupported row encoding", e.ID)
		}
		if e.RowEncodingVersion == rowdata.CurrentVersion {
			var before, after rowdata.Row
			var err error
			if e.Action == "UPDATE" || e.Action == "DELETE" {
				before, err = rowdata.Decode(e.BeforeJSON, e.RowEncodingVersion)
				if err != nil {
					return fmt.Errorf("event %d before image: %w", e.ID, err)
				}
			}
			if e.Action == "UPDATE" || e.Action == "INSERT" {
				after, err = rowdata.Decode(e.AfterJSON, e.RowEncodingVersion)
				if err != nil {
					return fmt.Errorf("event %d after image: %w", e.ID, err)
				}
			}
			if e.Action == "UPDATE" && !rowdata.SameColumns(before, after) {
				return fmt.Errorf("event %d: incomplete UPDATE image", e.ID)
			}
			if e.Action != "UPDATE" && e.Action != "INSERT" && e.Action != "DELETE" {
				return fmt.Errorf("event %d: unsupported action", e.ID)
			}
		}
		file, ok := files[e.FileID]
		if !ok {
			if err := tx.QueryRow("SELECT file_name, source_id FROM binlog_files WHERE id = ?", e.FileID).Scan(&file.name, &file.source); err != nil {
				return err
			}
			files[e.FileID] = file
		}
		if file.name != e.File {
			return fmt.Errorf("event %d: file identity does not match metadata", e.ID)
		}
		snapshotID, err := snapshots.persist(tx, e, file.source)
		if err != nil {
			return err
		}
		if _, err := stmt.Exec(e.File, e.Pos, e.Timestamp.Format(time.RFC3339), e.Action,
			e.SchemaName, e.TableName, e.BeforeJSON, e.AfterJSON, e.PKValue,
			e.FileID, e.EventStartPos, e.RowIndex, e.RowEncodingVersion, e.MetadataStatus, nullableID(snapshotID), nullableTableID(e), nullableText(e.BeforeKeyJSON), nullableText(e.AfterKeyJSON)); err != nil {
			return fmt.Errorf("insert event at %s:%d row %d: %w", e.File, e.EventStartPos, e.RowIndex, err)
		}
	}
	return nil
}

type Filter struct {
	PK       string // Exact recorded single-column key value, before or after.
	Key      string // Full typed key object, before or after; no partial composite keys.
	Schema   string
	Table    string
	Action   string
	SourceID string
	EventID  int64
	From     time.Time
	To       time.Time
	Limit    int
}

func (s *Store) QueryEvents(f Filter) ([]Event, error) {
	return s.QueryEventsContext(context.Background(), f)
}

type eventReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func (s *Store) QueryEventsContext(ctx context.Context, f Filter) ([]Event, error) {
	return s.queryEvents(ctx, s.db, f)
}

func (s *Store) queryEvents(ctx context.Context, reader eventReader, f Filter) ([]Event, error) {
	query := `SELECT e.id, e.file, e.pos, e.timestamp, e.action, e.schema_name, e.table_name,
		COALESCE(e.before_json, ''), COALESCE(e.after_json, ''), COALESCE(e.pk_value, '')`
	if s.version >= 1 {
		query += `, COALESCE(e.file_id, 0), COALESCE(b.source_id, ''), COALESCE(b.file_prefix, ''),
		COALESCE(b.file_sequence, 0), COALESCE(e.event_start_pos, 0), COALESCE(e.row_index, -1),
		e.row_encoding_version, e.metadata_status`
		if s.version >= 2 {
			query += `, COALESCE(e.schema_snapshot_id, 0), COALESCE(e.table_id, 0), COALESCE(e.before_key_json, ''), COALESCE(e.after_key_json, ''), COALESCE(m.origin, ''), COALESCE(m.metadata_json, ''), COALESCE(m.metadata_sha256, '') FROM events e LEFT JOIN binlog_files b ON b.id = e.file_id LEFT JOIN schema_snapshots m ON m.id = e.schema_snapshot_id AND m.source_id = b.source_id AND m.schema_name = e.schema_name AND m.table_name = e.table_name WHERE 1=1`
		} else {
			query += `, 0, 0, '', '', '', '', '' FROM events e LEFT JOIN binlog_files b ON b.id = e.file_id WHERE 1=1`
		}
	} else {
		query += ", 0, '', '', 0, 0, -1, 1, 'legacy', 0, 0, '', '', '', '', '' FROM events e WHERE 1=1"
		if f.SourceID != "" {
			return nil, s.RequireV1()
		}
	}

	if s.version >= 3 {
		query = strings.Replace(query, " FROM events e", ", COALESCE(et.transaction_id, ''), COALESCE(et.ordinal, -1) FROM events e", 1)
		query = strings.Replace(query, " WHERE 1=1", " LEFT JOIN event_transactions et ON et.event_id = e.id WHERE 1=1", 1)
	} else {
		query = strings.Replace(query, " FROM events e", ", '', -1 FROM events e", 1)
	}
	clause, args, err := filterSQL(f, s.version)
	if err != nil {
		return nil, err
	}
	query += clause
	if s.version >= 1 {
		query += " ORDER BY b.source_id, b.file_prefix, b.file_sequence, e.event_start_pos, e.row_index, e.timestamp, e.id"
	} else {
		query += " ORDER BY e.timestamp, e.pos, e.id"
	}
	if f.Limit > 0 {
		query += " LIMIT ?"
		args = append(args, f.Limit)
	}
	rows, err := reader.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var events []Event
	snapshots := map[int64]*metadata.Snapshot{}
	for rows.Next() {
		var e Event
		var ts, snapshotJSON, snapshotHash string
		if err := rows.Scan(&e.ID, &e.File, &e.Pos, &ts, &e.Action, &e.SchemaName, &e.TableName,
			&e.BeforeJSON, &e.AfterJSON, &e.PKValue, &e.FileID, &e.SourceID, &e.FilePrefix,
			&e.FileSequence, &e.EventStartPos, &e.RowIndex, &e.RowEncodingVersion, &e.MetadataStatus, &e.SchemaSnapshotID, &e.TableID, &e.BeforeKeyJSON, &e.AfterKeyJSON, &e.SnapshotOrigin, &snapshotJSON, &snapshotHash, &e.TransactionID, &e.TransactionOrdinal); err != nil {
			return nil, err
		}
		if snapshotJSON != "" {
			if cached := snapshots[e.SchemaSnapshotID]; cached != nil {
				e.Snapshot = cached
			} else {
				snapshot, err := metadata.DecodeSnapshot(snapshotJSON)
				if err != nil {
					return nil, fmt.Errorf("event %d snapshot: %w", e.ID, err)
				}
				_, digest, err := snapshot.Canonical()
				if err != nil || digest != snapshotHash {
					return nil, fmt.Errorf("event %d snapshot hash mismatch", e.ID)
				}
				e.Snapshot = &snapshot
				if len(snapshots) >= 256 {
					snapshots = map[int64]*metadata.Snapshot{}
				}
				snapshots[e.SchemaSnapshotID] = e.Snapshot
			}
		}
		if err := validateSnapshotEvent(e); err != nil {
			return nil, err
		}

		e.Timestamp, err = time.Parse(time.RFC3339, ts)
		if err != nil {
			return nil, fmt.Errorf("event %d timestamp: %w", e.ID, err)
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

func (s *Store) QueryOperationEvents(f Filter, reverse bool) ([]Event, error) {
	f.Limit = 0 // Never silently cut the selected operation's range.
	events, err := s.QueryEvents(f)
	if err != nil {
		return nil, err
	}
	return OrderEvents(events, reverse)
}

// OrderEvents validates the selected stream before producing any executable SQL.
func OrderEvents(events []Event, reverse bool) ([]Event, error) {
	ordered := append([]Event(nil), events...)
	for i, e := range ordered {
		if e.FileID <= 0 || e.SourceID == "" || e.FilePrefix == "" || e.FileSequence < 0 || e.EventStartPos < 4 || e.RowIndex < 0 || (e.MetadataStatus != "ordered" && e.MetadataStatus != "verified") {
			return nil, fmt.Errorf("event %d has legacy or incomplete ordering metadata: rescan binlogs into a new --index (old events and IDs remain available for list)", e.ID)
		}
		if i > 0 && e.SourceID != ordered[0].SourceID {
			return nil, fmt.Errorf("selection includes multiple binlog sources: select one with --source-id or the Source ID field")
		}
		if i > 0 && e.FilePrefix != ordered[0].FilePrefix {
			return nil, fmt.Errorf("selection includes incompatible binlog file prefixes; use a separate source ID for each binlog stream")
		}
	}
	sort.Slice(ordered, func(i, j int) bool {
		a, b := ordered[i], ordered[j]
		if reverse {
			a, b = b, a
		}
		if a.FileSequence != b.FileSequence {
			return a.FileSequence < b.FileSequence
		}
		if a.EventStartPos != b.EventStartPos {
			return a.EventStartPos < b.EventStartPos
		}
		return a.RowIndex < b.RowIndex
	})
	return ordered, nil
}

func (s *Store) Summary() (map[string]int, error) {
	rows, err := s.db.Query("SELECT action, COUNT(*) FROM events GROUP BY action")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := map[string]int{}
	for rows.Next() {
		var action string
		var count int
		if err := rows.Scan(&action, &count); err != nil {
			return nil, err
		}
		result[action] = count
	}
	return result, rows.Err()
}
