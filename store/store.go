package store

import (
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

type Event struct {
	ID         int64
	File       string
	Pos        uint32
	Timestamp  time.Time
	Action     string
	SchemaName string
	TableName  string
	BeforeJSON string
	AfterJSON  string
	PKValue    string
}

type Store struct {
	db *sql.DB
}

func New(path string) (*Store, error) {
	db, err := sql.Open("sqlite", path+"?_journal=WAL&_timeout=10000")
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1) // single writer
	s := &Store{db: db}
	if err := s.migrate(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Store) InsertBatch(events []Event) error {
	if len(events) == 0 {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare(`
		INSERT INTO events
			(file, pos, timestamp, action, schema_name, table_name, before_json, after_json, pk_value)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		return err
	}
	defer stmt.Close()

	for _, e := range events {
		_, err := stmt.Exec(
			e.File, e.Pos,
			e.Timestamp.Format(time.RFC3339),
			e.Action, e.SchemaName, e.TableName,
			e.BeforeJSON, e.AfterJSON, e.PKValue,
		)
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) InsertEvent(e Event) error {
	_, err := s.db.Exec(`
		INSERT INTO events
			(file, pos, timestamp, action, schema_name, table_name, before_json, after_json, pk_value)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
	`,
		e.File,
		e.Pos,
		e.Timestamp.Format(time.RFC3339),
		e.Action,
		e.SchemaName,
		e.TableName,
		e.BeforeJSON,
		e.AfterJSON,
		e.PKValue,
	)
	return err
}

type Filter struct {
	Schema string
	Table  string
	Action string
	From   time.Time
	To     time.Time
	Limit  int
}

func (s *Store) QueryEvents(f Filter) ([]Event, error) {
	query := `SELECT id, file, pos, timestamp, action, schema_name, table_name, before_json, after_json, pk_value
	          FROM events WHERE 1=1`
	args := []interface{}{}

	if f.Schema != "" {
		query += " AND schema_name = ?"
		args = append(args, f.Schema)
	}
	if f.Table != "" {
		query += " AND table_name = ?"
		args = append(args, f.Table)
	}
	if f.Action != "" {
		query += " AND action = ?"
		args = append(args, f.Action)
	}
	if !f.From.IsZero() {
		query += " AND timestamp >= ?"
		args = append(args, f.From.Format(time.RFC3339))
	}
	if !f.To.IsZero() {
		query += " AND timestamp <= ?"
		args = append(args, f.To.Format(time.RFC3339))
	}
	query += " ORDER BY timestamp ASC, pos ASC"
	if f.Limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", f.Limit)
	}

	rows, err := s.db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var events []Event
	for rows.Next() {
		var e Event
		var ts string
		err := rows.Scan(
			&e.ID, &e.File, &e.Pos, &ts,
			&e.Action, &e.SchemaName, &e.TableName,
			&e.BeforeJSON, &e.AfterJSON, &e.PKValue,
		)
		if err != nil {
			return nil, err
		}
		e.Timestamp, _ = time.Parse(time.RFC3339, ts)
		events = append(events, e)
	}
	return events, nil
}

func (s *Store) ClearFile(file string) error {
	_, err := s.db.Exec(`DELETE FROM events WHERE file = ?`, file)
	return err
}

func (s *Store) Summary() (map[string]int, error) {
	rows, err := s.db.Query(`
		SELECT action, COUNT(*) FROM events GROUP BY action
	`)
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
	return result, nil
}

func (s *Store) migrate() error {
	_, err := s.db.Exec(`
		CREATE TABLE IF NOT EXISTS events (
			id          INTEGER PRIMARY KEY AUTOINCREMENT,
			file        TEXT    NOT NULL,
			pos         INTEGER NOT NULL,
			timestamp   DATETIME NOT NULL,
			action      TEXT    NOT NULL,
			schema_name TEXT    NOT NULL,
			table_name  TEXT    NOT NULL,
			before_json TEXT,
			after_json  TEXT,
			pk_value    TEXT
		);
		CREATE TABLE IF NOT EXISTS scanned_files (
			file        TEXT PRIMARY KEY,
			scanned_at  DATETIME NOT NULL,
			event_count INTEGER NOT NULL
		);
		CREATE INDEX IF NOT EXISTS idx_events_table
			ON events (schema_name, table_name);
		CREATE INDEX IF NOT EXISTS idx_events_timestamp
			ON events (timestamp);
		CREATE INDEX IF NOT EXISTS idx_events_action
			ON events (action);
	`)
	return err
}

func (s *Store) IsFileScanned(file string) bool {
	var count int
	err := s.db.QueryRow(
		`SELECT COUNT(*) FROM scanned_files WHERE file = ?`, file,
	).Scan(&count)
	return err == nil && count > 0
}

func (s *Store) MarkFileScanned(file string, eventCount int) error {
	_, err := s.db.Exec(`
		INSERT OR REPLACE INTO scanned_files (file, scanned_at, event_count)
		VALUES (?, ?, ?)
	`, file, time.Now().Format(time.RFC3339), eventCount)
	return err
}
