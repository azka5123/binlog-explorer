package store

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func SourceID(dir, explicit string) (string, error) {
	if id := strings.TrimSpace(explicit); id != "" {
		return id, nil
	}
	canonical, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	canonical, err = filepath.EvalSymlinks(canonical)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("folder-%x", sha256.Sum256([]byte(canonical))), nil
}

func FileSequence(name string) (string, int64, error) {
	if filepath.Base(name) != name {
		return "", 0, fmt.Errorf("binlog name must be a basename")
	}
	i := strings.LastIndexByte(name, '.')
	if i < 1 || (name[:i] != "mysql-bin" && name[:i] != "binlog") || i == len(name)-1 {
		return "", 0, fmt.Errorf("invalid binlog filename %q", name)
	}
	for _, c := range name[i+1:] {
		if c < '0' || c > '9' {
			return "", 0, fmt.Errorf("invalid numeric binlog suffix %q", name)
		}
	}
	sequence, err := strconv.ParseInt(name[i+1:], 10, 64)
	if err != nil {
		return "", 0, fmt.Errorf("invalid binlog sequence: %w", err)
	}
	return name[:i], sequence, nil
}

func (s *Store) FileScanned(source, file string) (bool, error) {
	if err := s.RequireV1(); err != nil {
		return false, err
	}
	var count int
	err := s.db.QueryRow(`SELECT COUNT(*) FROM binlog_files WHERE source_id = ? AND file_name = ? AND last_scanned_at IS NOT NULL`, source, file).Scan(&count)
	return count > 0, err
}

// CommitFile publishes a successfully parsed file and its events atomically.
func (s *Store) CommitFile(source, file string, events []Event, replace bool) error {
	if err := s.RequireCurrent(); err != nil {
		return err
	}
	if strings.TrimSpace(source) == "" {
		return fmt.Errorf("source ID is required")
	}
	prefix, sequence, err := FileSequence(file)
	if err != nil {
		return err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("INSERT INTO binlog_sources(id, label) VALUES (?, ?) ON CONFLICT(id) DO NOTHING", source, source); err != nil {
		return err
	}
	var fileID int64
	var scanned sql.NullString
	err = tx.QueryRow("SELECT id, last_scanned_at FROM binlog_files WHERE source_id = ? AND file_name = ?", source, file).Scan(&fileID, &scanned)
	if err != nil && err != sql.ErrNoRows {
		return err
	}
	if err == sql.ErrNoRows {
		res, err := tx.Exec("INSERT INTO binlog_files(source_id, file_name, file_prefix, file_sequence) VALUES (?, ?, ?, ?)", source, file, prefix, sequence)
		if err != nil {
			return err
		}
		fileID, err = res.LastInsertId()
		if err != nil {
			return err
		}
	} else if scanned.Valid && !replace {
		return fmt.Errorf("file %s is already scanned for source %s; use --clear to replace it", file, source)
	}
	if replace {
		if err := clearTransactions(tx, FileCheckpoint{FileID: fileID, SourceID: source, FileName: file}); err != nil {
			return err
		}
	}
	prepared := append([]Event(nil), events...)
	for i := range prepared {
		if prepared[i].File != file {
			return fmt.Errorf("parsed event belongs to a different binlog file")
		}
		prepared[i].FileID = fileID
	}
	if err := insertEvents(tx, prepared); err != nil {
		return err
	}
	if _, err := tx.Exec(`UPDATE binlog_files SET event_count = ?, last_scanned_at = ?,
		header_sha256 = NULL, observed_size = NULL, next_pos = NULL, prefix_sha256 = NULL WHERE id = ?`, len(events), time.Now().UTC().Format(time.RFC3339), fileID); err != nil {
		return err
	}
	return tx.Commit()
}
