package store

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// FileCheckpoint identifies the canonical prefix already published for a source.
// NextPos == 0 means an older whole-file scan without a resumable checkpoint.
type FileCheckpoint struct {
	FileID       int64
	FileName     string
	SourceID     string
	NextPos      int64
	ObservedSize int64
	PrefixSHA256 string
	HeaderSHA256 string
	EventCount   int64
}

type checkpointReader interface {
	QueryRow(string, ...any) *sql.Row
}

func readCheckpoint(db checkpointReader, source, file string) (FileCheckpoint, error) {
	cp := FileCheckpoint{SourceID: source, FileName: file}
	err := db.QueryRow(`SELECT id, COALESCE(next_pos, 0), COALESCE(observed_size, 0),
		COALESCE(prefix_sha256, ''), COALESCE(header_sha256, ''), event_count
		FROM binlog_files WHERE source_id = ? AND file_name = ?`, source, file).
		Scan(&cp.FileID, &cp.NextPos, &cp.ObservedSize, &cp.PrefixSHA256, &cp.HeaderSHA256, &cp.EventCount)
	if err == sql.ErrNoRows {
		err = nil
	}
	return cp, err
}

func (s *Store) Checkpoint(source, file string) (FileCheckpoint, error) {
	if err := s.RequireV1(); err != nil {
		return FileCheckpoint{}, err
	}
	return readCheckpoint(s.db, source, file)
}

// ScanBatch ends at a complete binary event, even if that event has no rows.
type ScanBatch struct {
	Transactions *TransactionBatch
	Events       []Event
	NextPos      int64
	ObservedSize int64
	PrefixSHA256 string
	HeaderSHA256 string
}

// FileScan publishes normal batches independently. A clear scan holds one
// transaction until Finish, so errors never expose a partially rebuilt file.
type FileScan struct {
	store          *Store
	checkpoint     FileCheckpoint
	tx             *sql.Tx
	closed         bool
	transactionCP  TransactionCheckpoint
	previousFileID int64
	previousHash   string
}

func (s *Store) BeginFileScan(source, file string, clear bool) (*FileScan, error) {
	if err := s.RequireCurrent(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(source) == "" {
		return nil, fmt.Errorf("source ID is required")
	}
	if _, _, err := FileSequence(file); err != nil {
		return nil, err
	}
	w := &FileScan{store: s}
	var reader checkpointReader = s.db
	if clear {
		tx, err := s.db.Begin()
		if err != nil {
			return nil, err
		}
		w.tx, reader = tx, tx
	}
	cp, err := readCheckpoint(reader, source, file)
	if err != nil {
		w.Close()
		return nil, err
	}
	w.checkpoint = cp
	if clear {
		if err := ensureScanFile(w.tx, &w.checkpoint); err != nil {
			w.Close()
			return nil, err
		}
		if err := clearTransactions(w.tx, w.checkpoint); err != nil {
			w.Close()
			return nil, err
		}
		if _, err := w.tx.Exec(`UPDATE binlog_files SET next_pos = NULL, prefix_sha256 = NULL,
			header_sha256 = NULL, observed_size = NULL, event_count = 0, last_scanned_at = NULL WHERE id = ?`, w.checkpoint.FileID); err != nil {
			w.Close()
			return nil, err
		}
		w.checkpoint.NextPos, w.checkpoint.ObservedSize, w.checkpoint.EventCount = 0, 0, 0
		w.checkpoint.PrefixSHA256, w.checkpoint.HeaderSHA256 = "", ""
	} else if cp.FileID != 0 && cp.NextPos == 0 {
		return nil, fmt.Errorf("file %s has no resumable checkpoint; rescan with --clear or use a new --index", file)
	} else if cp.NextPos != 0 && (cp.NextPos < 4 || cp.ObservedSize < cp.NextPos || !validHash(cp.PrefixSHA256) || !validHash(cp.HeaderSHA256)) {
		return nil, fmt.Errorf("file %s has incomplete checkpoint metadata; rescan with --clear or use a new --index", file)
	}
	return w, nil
}

func ensureScanFile(tx *sql.Tx, cp *FileCheckpoint) error {
	if cp.FileID != 0 {
		return nil
	}
	prefix, sequence, err := FileSequence(cp.FileName)
	if err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT INTO binlog_sources(id, label) VALUES (?, ?) ON CONFLICT(id) DO NOTHING", cp.SourceID, cp.SourceID); err != nil {
		return err
	}
	// The unique source/prefix/sequence key also rejects alternate spellings of
	// the same numeric filename; never mix two physical files under one identity.
	result, err := tx.Exec("INSERT INTO binlog_files(source_id, file_name, file_prefix, file_sequence) VALUES (?, ?, ?, ?)", cp.SourceID, cp.FileName, prefix, sequence)
	if err != nil {
		return fmt.Errorf("create file identity %s: %w", cp.FileName, err)
	}
	cp.FileID, err = result.LastInsertId()
	return err
}

func validHash(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == 32 && value == strings.ToLower(value)
}

func (w *FileScan) Checkpoint() FileCheckpoint { return w.checkpoint }

func (w *FileScan) Write(batch ScanBatch) (err error) {
	defer func() {
		if err != nil && w.tx != nil {
			w.Close()
		}
	}()
	if w.closed {
		return fmt.Errorf("file scan is closed")
	}
	previous := w.checkpoint
	start := previous.NextPos
	if start == 0 {
		start = 4
	}
	if batch.NextPos < start || batch.ObservedSize < batch.NextPos || batch.ObservedSize < previous.ObservedSize ||
		!validHash(batch.PrefixSHA256) || !validHash(batch.HeaderSHA256) || (batch.NextPos == start && len(batch.Events) != 0) {
		return fmt.Errorf("invalid or regressing file checkpoint")
	}
	if previous.NextPos > 0 && batch.NextPos == previous.NextPos &&
		(batch.PrefixSHA256 != previous.PrefixSHA256 || batch.HeaderSHA256 != previous.HeaderSHA256) {
		return fmt.Errorf("hash changed without advancing the checkpoint")
	}
	for _, e := range batch.Events {
		if e.File != previous.FileName || e.EventStartPos < start || e.EventStartPos >= batch.NextPos {
			return fmt.Errorf("event lies outside the checkpoint batch")
		}
	}
	tx := w.tx
	if tx == nil {
		var err error
		tx, err = w.store.db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
	}
	current, err := readCheckpoint(tx, previous.SourceID, previous.FileName)
	if err != nil {
		return err
	}
	if current != previous {
		return fmt.Errorf("checkpoint changed during scan of %s; retry the scan", previous.FileName)
	}
	next := previous
	if err := ensureScanFile(tx, &next); err != nil {
		return err
	}
	prepared := make([]Event, len(batch.Events))
	copy(prepared, batch.Events)
	for i := range prepared {
		prepared[i].FileID = next.FileID
	}
	if err := insertEvents(tx, prepared); err != nil {
		return err
	}
	if err := w.writeTransactions(tx, next, batch); err != nil {
		return err
	}
	next.NextPos, next.ObservedSize = batch.NextPos, batch.ObservedSize
	next.PrefixSHA256, next.HeaderSHA256 = batch.PrefixSHA256, batch.HeaderSHA256
	next.EventCount += int64(len(prepared))
	if _, err := tx.Exec(`UPDATE binlog_files SET next_pos = ?, observed_size = ?, prefix_sha256 = ?,
		header_sha256 = ?, event_count = ?, last_scanned_at = ? WHERE id = ?`, next.NextPos,
		next.ObservedSize, next.PrefixSHA256, next.HeaderSHA256, next.EventCount,
		time.Now().UTC().Format(time.RFC3339Nano), next.FileID); err != nil {
		return err
	}
	if w.tx == nil {
		if err := tx.Commit(); err != nil {
			return err
		}
	}

	if batch.Transactions != nil {
		// Read before releasing the writer transaction; it also validates state.
		// All errors were checked before COMMIT above.
		raw, _ := json.Marshal(batch.Transactions.State)
		prevID, prevHash := w.previousFileID, w.previousHash
		if w.transactionCP.FileID != 0 {
			prevID, prevHash = w.transactionCP.PreviousFileID, w.transactionCP.PreviousHash
		}
		w.transactionCP = TransactionCheckpoint{next.FileID, next.NextPos, prevID, prevHash, string(raw), fmt.Sprintf("%x", sha256.Sum256(raw))}
	}
	w.checkpoint = next
	return nil
}

func (w *FileScan) Finish() error {
	if w.closed {
		return fmt.Errorf("file scan is closed")
	}
	if w.checkpoint.NextPos < 4 {
		w.Close()
		return fmt.Errorf("cannot finish without a complete checkpoint")
	}
	if w.tx != nil {
		if err := w.tx.Commit(); err != nil {
			return err
		}
	}
	w.closed = true
	return nil
}

func (w *FileScan) Close() error {
	if w.closed {
		return nil
	}
	w.closed = true
	if w.tx != nil {
		return w.tx.Rollback()
	}
	return nil
}
