package store

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"binlog-explorer/transactions"
)

// TransactionBatch is published with the row batch and its physical checkpoint.
// Updated holds the latest observation of each group touched in this batch.
type TransactionBatch struct {
	State   transactions.State
	Updated []transactions.Transaction
}

type TransactionCheckpoint struct {
	FileID         int64
	NextPos        int64
	PreviousFileID int64
	PreviousHash   string
	JSON           string
	Hash           string
}

func readTransactionCheckpoint(db checkpointReader, fileID int64) (TransactionCheckpoint, error) {
	var c TransactionCheckpoint
	var version int
	err := db.QueryRow(`SELECT file_id, next_pos, COALESCE(previous_file_id,0), COALESCE(previous_state_sha256,''), state_json, state_sha256, parser_version FROM transaction_file_checkpoints WHERE file_id = ?`, fileID).Scan(&c.FileID, &c.NextPos, &c.PreviousFileID, &c.PreviousHash, &c.JSON, &c.Hash, &version)
	if err == sql.ErrNoRows {
		return c, nil
	}
	if err != nil {
		return c, err
	}
	if (c.PreviousFileID == 0 && c.PreviousHash != "") || (c.PreviousFileID != 0 && !validHash(c.PreviousHash)) || version != 1 || !validHash(c.Hash) || fmt.Sprintf("%x", sha256.Sum256([]byte(c.JSON))) != c.Hash {
		return c, fmt.Errorf("invalid transaction checkpoint hash/version")
	}
	tracker, err := transactions.Restore([]byte(c.JSON))
	if err != nil {
		return c, err
	}
	var source, file string
	if err := db.QueryRow("SELECT source_id, file_name FROM binlog_files WHERE id = ?", fileID).Scan(&source, &file); err != nil {
		return c, err
	}
	state := tracker.State()
	if state.SourceID != source || (state.Next == nil && c.NextPos != 4) || (state.Next != nil && (state.Next.File != file || state.Next.Pos != c.NextPos)) {
		return c, fmt.Errorf("transaction checkpoint differs from file/source")
	}
	return c, nil
}

// TransactionTracker restores exactly the saved offset. A new file inherits
// the preceding file's state; decoding the old prefix must not feed it again.
func (w *FileScan) TransactionTracker() (*transactions.Tracker, error) {
	var reader checkpointReader = w.store.db
	if w.tx != nil {
		reader = w.tx
	}
	c, err := readTransactionCheckpoint(reader, w.checkpoint.FileID)
	if err != nil {
		return nil, err
	}
	if w.checkpoint.NextPos > 0 {
		if c.FileID == 0 || c.NextPos != w.checkpoint.NextPos {
			return nil, fmt.Errorf("file has no proven transaction checkpoint; rescan into a new --index or safely --clear the last file")
		}
		w.transactionCP = c
		return transactions.Restore([]byte(c.JSON))
	}
	prefix, seq, _ := FileSequence(w.checkpoint.FileName)
	var different int
	if err := reader.QueryRow("SELECT COUNT(*) FROM binlog_files WHERE source_id = ? AND file_prefix != ?", w.checkpoint.SourceID, prefix).Scan(&different); err != nil {
		return nil, err
	}
	if different > 0 {
		return nil, fmt.Errorf("source contains incompatible binlog streams; use a separate source ID")
	}
	var prevID int64
	var prevPos, prevSize sql.NullInt64
	err = reader.QueryRow(`SELECT id,next_pos,observed_size FROM binlog_files WHERE source_id = ? AND file_prefix = ? AND file_sequence < ? ORDER BY file_sequence DESC LIMIT 1`, w.checkpoint.SourceID, prefix, seq).Scan(&prevID, &prevPos, &prevSize)
	if err == sql.ErrNoRows {
		return transactions.New(w.checkpoint.SourceID)
	}
	if err != nil {
		return nil, err
	}
	c, err = readTransactionCheckpoint(reader, prevID)
	if err != nil {
		return nil, err
	}
	if c.FileID == 0 || !prevPos.Valid || !prevSize.Valid || c.NextPos != prevPos.Int64 || prevPos.Int64 != prevSize.Int64 || prevPos.Int64 == 4 {
		return nil, fmt.Errorf("preceding file is pending or lacks transaction state; finish/rescan it before advancing the source")
	}
	w.previousFileID, w.previousHash = prevID, c.Hash
	tracker, err := transactions.Restore([]byte(c.JSON))
	if err != nil {
		return nil, err
	}
	if err := tracker.EnterFile(w.checkpoint.FileName); err != nil {
		return nil, err
	}
	return tracker, nil
}

func clearTransactions(tx *sql.Tx, cp FileCheckpoint) error {
	prefix, seq, _ := FileSequence(cp.FileName)
	var later, cross int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM binlog_files WHERE source_id = ? AND file_prefix = ? AND file_sequence > ?`, cp.SourceID, prefix, seq).Scan(&later); err != nil {
		return err
	}
	if err := tx.QueryRow(`SELECT COUNT(*) FROM source_transactions t WHERE
 (t.start_file_id = ? AND t.end_file_id IS NOT NULL AND t.end_file_id != ?) OR
 (t.start_file_id != ? AND (t.end_file_id = ? OR EXISTS (SELECT 1 FROM event_transactions et JOIN events e ON e.id = et.event_id WHERE et.transaction_id=t.id AND e.file_id = ?)))`, cp.FileID, cp.FileID, cp.FileID, cp.FileID, cp.FileID).Scan(&cross); err != nil {
		return err
	}
	if later > 0 || cross > 0 {
		return fmt.Errorf("clear would invalidate cross-file transactions or later checkpoints; rescan into a new --index")
	}
	// Event membership is removed first, preserving FK integrity.
	if _, err := tx.Exec("DELETE FROM events WHERE file_id = ?", cp.FileID); err != nil {
		return err
	}
	if _, err := tx.Exec("DELETE FROM transaction_file_checkpoints WHERE file_id = ?", cp.FileID); err != nil {
		return err
	}
	_, err := tx.Exec("DELETE FROM source_transactions WHERE start_file_id = ?", cp.FileID)
	return err
}

func (w *FileScan) writeTransactions(tx *sql.Tx, cp FileCheckpoint, batch ScanBatch) error {
	current, err := readTransactionCheckpoint(tx, cp.FileID)
	if err != nil {
		return err
	}
	if current != w.transactionCP {
		return fmt.Errorf("transaction checkpoint changed during scan; retry")
	}
	if batch.Transactions == nil {
		if current.FileID != 0 {
			return fmt.Errorf("tracked file requires transaction state on every batch")
		}
		return nil
	}
	prefix, seq, _ := FileSequence(cp.FileName)
	var later int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM binlog_files WHERE source_id=? AND file_prefix=? AND file_sequence>?`, cp.SourceID, prefix, seq).Scan(&later); err != nil {
		return err
	}
	if later > 0 && (current.FileID == 0 || batch.NextPos != current.NextPos) {
		return fmt.Errorf("earlier file cannot advance after later files were indexed; rebuild into a new --index")
	}
	prevID, prevHash := w.previousFileID, w.previousHash
	if current.FileID != 0 {
		prevID, prevHash = current.PreviousFileID, current.PreviousHash
	}
	if prevID != 0 {
		prev, err := readTransactionCheckpoint(tx, prevID)
		if err != nil {
			return err
		}
		if prev.Hash != prevHash {
			return fmt.Errorf("preceding transaction state changed; rebuild or retry in source order")
		}
	} else {
		var count int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM binlog_files WHERE source_id=? AND file_prefix=? AND file_sequence<?`, cp.SourceID, prefix, seq).Scan(&count); err != nil {
			return err
		}
		if count != 0 {
			return fmt.Errorf("preceding file appeared during scan; retry in source order")
		}
	}
	state := batch.Transactions.State
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	if _, err := transactions.Restore(raw); err != nil {
		return err
	}
	if state.SourceID != cp.SourceID || (state.Next == nil && batch.NextPos != 4) || (state.Next != nil && (state.Next.File != cp.FileName || state.Next.Pos != batch.NextPos)) {
		return fmt.Errorf("transaction state lies outside batch checkpoint")
	}
	for _, t := range batch.Transactions.Updated {
		if err := t.Validate(); err != nil {
			return err
		}
		if t.SourceID != cp.SourceID {
			return fmt.Errorf("transaction belongs to another source")
		}
		var startID int64
		if err := tx.QueryRow("SELECT id FROM binlog_files WHERE source_id=? AND file_name=?", t.SourceID, t.Start.File).Scan(&startID); err != nil {
			return err
		}
		var endID any
		var endPos any
		if t.End != nil {
			var id int64
			if err := tx.QueryRow("SELECT id FROM binlog_files WHERE source_id=? AND file_name=?", t.SourceID, t.End.File).Scan(&id); err != nil {
				return err
			}
			endID, endPos = id, t.End.Pos
		}
		var oldStatus string
		var oldCount int64
		var oldEnd sql.NullInt64
		err := tx.QueryRow("SELECT status, row_count, end_pos FROM source_transactions WHERE id=?", t.ID).Scan(&oldStatus, &oldCount, &oldEnd)
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		if err == nil && (oldEnd.Valid || t.RowCount < oldCount || (oldStatus != transactions.Open && oldStatus != transactions.Unknown)) {
			return fmt.Errorf("cannot rewrite a closed/regressing source transaction")
		}
		if _, err := tx.Exec(`INSERT INTO source_transactions(id,source_id,start_file_id,start_pos,end_file_id,end_pos,gtid,xid,status,begin_known,row_count,unsupported,started_at,ended_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET end_file_id=excluded.end_file_id,end_pos=excluded.end_pos,xid=excluded.xid,status=excluded.status,begin_known=excluded.begin_known,row_count=excluded.row_count,unsupported=excluded.unsupported,ended_at=excluded.ended_at`, t.ID, t.SourceID, startID, t.Start.Pos, endID, endPos, nullableText(t.GTID), nullableText(t.XID), t.Status, t.BeginKnown, t.RowCount, nullableText(t.Unsupported), t.StartedAt.Format(time.RFC3339), t.EndedAt.Format(time.RFC3339)); err != nil {
			return err
		}
	}

	if active := state.Active; active != nil {
		stored, err := loadTransaction(tx, active.ID)
		if err != nil {
			return err
		}
		if stored.End != nil || stored.RowCount != active.RowCount || stored.Status != active.Status || stored.GTID != active.GTID || stored.Unsupported != active.Unsupported || stored.Start != active.Start || stored.SourceID != active.SourceID {
			return fmt.Errorf("active state differs from persisted transaction")
		}
	}
	priorJSON := current.JSON
	if priorJSON == "" && prevID != 0 {
		prev, err := readTransactionCheckpoint(tx, prevID)
		if err != nil {
			return err
		}
		priorJSON = prev.JSON
	}
	if priorJSON != "" {
		prior, err := transactions.Restore([]byte(priorJSON))
		if err != nil {
			return err
		}
		if old := prior.State().Active; old != nil && (state.Active == nil || state.Active.ID != old.ID) {
			stored, err := loadTransaction(tx, old.ID)
			if err != nil {
				return err
			}
			if stored.End == nil {
				return fmt.Errorf("closed source state was not persisted with checkpoint")
			}
		}
	}
	memberships := map[string]transactions.Transaction{}
	var membershipStmt *sql.Stmt
	if len(batch.Events) > 0 {
		membershipStmt, err = tx.Prepare(`INSERT INTO event_transactions(event_id,transaction_id,ordinal) SELECT id,?,? FROM events WHERE file_id=? AND event_start_pos=? AND row_index=?`)
		if err != nil {
			return err
		}
		defer membershipStmt.Close()
	}
	for _, e := range batch.Events {
		if e.TransactionID == "" || e.TransactionOrdinal < 0 {
			return fmt.Errorf("row has no transaction assignment")
		}

		t, ok := memberships[e.TransactionID]
		if !ok {
			var err error
			t, err = loadTransaction(tx, e.TransactionID)
			if err != nil {
				return err
			}
			memberships[e.TransactionID] = t
		}
		p := transactions.Position{File: e.File, Pos: e.EventStartPos}
		n, err := transactions.Compare(t.Start, p)
		if err != nil || n > 0 || t.SourceID != cp.SourceID || e.TransactionOrdinal >= t.RowCount {
			return fmt.Errorf("invalid row transaction ordinal/source/start")
		}
		if t.End != nil {
			n, err := transactions.Compare(p, *t.End)
			if err != nil || n >= 0 {
				return fmt.Errorf("row lies beyond transaction end")
			}
		}
		if _, err := membershipStmt.Exec(e.TransactionID, e.TransactionOrdinal, cp.FileID, e.EventStartPos, e.RowIndex); err != nil {
			return err
		}
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(raw))
	_, err = tx.Exec(`INSERT INTO transaction_file_checkpoints(file_id,next_pos,previous_file_id,previous_state_sha256,state_json,state_sha256,parser_version) VALUES(?,?,?,?,?,?,1) ON CONFLICT(file_id) DO UPDATE SET next_pos=excluded.next_pos,state_json=excluded.state_json,state_sha256=excluded.state_sha256`, cp.FileID, batch.NextPos, nullableID(prevID), nullableText(prevHash), string(raw), hash)
	return err
}
