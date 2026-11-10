package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"binlog-explorer/metadata"
	"binlog-explorer/transactions"
)

const MaxPageSize = 200
const MaxDetailBytes = 8 * 1024 * 1024

type PageRequest struct {
	Size   int
	Cursor string
}
type EventPage struct {
	Events      []Event // Summaries only: no row images or snapshot definitions.
	NextCursor  string
	Cursor      string
	HighWaterID int64
}
type pagePosition struct {
	Source, Prefix       string
	Sequence, Start, Row int64
	Timestamp            string
	Pos                  uint32
	ID                   int64
}
type pageCursor struct {
	Version       int
	SchemaVersion int
	IndexIdentity string
	FilterHash    string
	HighWater     int64
	After         pagePosition
	Start         bool
}

func filterHash(f Filter) string {
	f.Limit = 0
	f.From = f.From.UTC()
	f.To = f.To.UTC()
	raw, _ := json.Marshal(f)
	return fmt.Sprintf("%x", sha256.Sum256(raw))
}

// QueryPage freezes an ID high-water mark to exclude subsequent inserts, then
// seeks after a total source-position order. No OFFSET scan or COUNT(*) needed.
func (s *Store) QueryPage(ctx context.Context, f Filter, request PageRequest) (EventPage, error) {
	var page EventPage
	if request.Size == 0 {
		request.Size = 50
	}
	if request.Size < 1 || request.Size > MaxPageSize {
		return page, fmt.Errorf("page size must be 1–%d", MaxPageSize)
	}
	clause, args, err := filterSQL(f, s.version)
	if err != nil {
		return page, err
	}
	c := pageCursor{Version: 1, SchemaVersion: s.version, IndexIdentity: s.cursorIdentity, FilterHash: filterHash(f), Start: true}
	if request.Cursor != "" {
		if len(request.Cursor) > 8192 {
			return page, fmt.Errorf("invalid page cursor")
		}
		raw, err := base64.RawURLEncoding.DecodeString(request.Cursor)
		c = pageCursor{}
		if err != nil || metadata.StrictJSON(raw, &c) != nil || c.Version != 1 || c.SchemaVersion != s.version || c.IndexIdentity != s.cursorIdentity || c.FilterHash != filterHash(f) || c.HighWater < 0 || (c.Start && c.After != (pagePosition{})) || (!c.Start && (c.After.ID < 1 || c.After.ID > c.HighWater)) {
			return page, fmt.Errorf("cursor does not match this filter/index version; refresh from first page")
		}
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return page, err
	}
	defer tx.Rollback()
	if request.Cursor == "" {
		if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(id),0) FROM events").Scan(&c.HighWater); err != nil {
			return page, err
		}
	}
	page.HighWaterID = c.HighWater
	rawCursor, _ := json.Marshal(c)
	page.Cursor = base64.RawURLEncoding.EncodeToString(rawCursor)
	query := `SELECT e.id,e.file,e.pos,e.timestamp,e.action,e.schema_name,e.table_name,CASE WHEN length(e.pk_value)>2048 THEN substr(e.pk_value,1,2048)||' … (key label truncated)' ELSE COALESCE(e.pk_value,'') END`
	order := []string{"e.timestamp", "e.pos", "e.id"}
	var after []any
	if s.version >= 1 {
		query += `,COALESCE(e.file_id,0),COALESCE(b.source_id,''),COALESCE(b.file_prefix,''),COALESCE(b.file_sequence,0),COALESCE(e.event_start_pos,0),COALESCE(e.row_index,-1),e.row_encoding_version,e.metadata_status`
		order = []string{"COALESCE(b.source_id,'')", "COALESCE(b.file_prefix,'')", "COALESCE(b.file_sequence,0)", "COALESCE(e.event_start_pos,0)", "COALESCE(e.row_index,-1)", "e.timestamp", "e.id"}
		after = []any{c.After.Source, c.After.Prefix, c.After.Sequence, c.After.Start, c.After.Row, c.After.Timestamp, c.After.ID}
	} else {
		query += `,0,'','',0,0,-1,1,'legacy'`
		after = []any{c.After.Timestamp, c.After.Pos, c.After.ID}
	}
	if s.version >= 3 {
		query += `,COALESCE(et.transaction_id,''),COALESCE(et.ordinal,-1)`
	} else {
		query += `,'',-1`
	}
	query += " FROM events e"
	if s.version >= 1 {
		query += " LEFT JOIN binlog_files b ON b.id=e.file_id"
	}
	if s.version >= 3 {
		query += " LEFT JOIN event_transactions et ON et.event_id=e.id"
	}
	query += " WHERE e.id<=?" + clause
	args = append([]any{c.HighWater}, args...)
	if !c.Start {
		query += " AND (" + strings.Join(order, ",") + ")>(" + strings.TrimSuffix(strings.Repeat("?,", len(order)), ",") + ")"
		args = append(args, after...)
	}
	query += " ORDER BY " + strings.Join(order, ",") + " LIMIT ?"
	args = append(args, request.Size+1)
	rows, err := tx.QueryContext(ctx, query, args...)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	var positions []pagePosition
	for rows.Next() {
		var e Event
		var ts string
		if err := rows.Scan(&e.ID, &e.File, &e.Pos, &ts, &e.Action, &e.SchemaName, &e.TableName, &e.PKValue, &e.FileID, &e.SourceID, &e.FilePrefix, &e.FileSequence, &e.EventStartPos, &e.RowIndex, &e.RowEncodingVersion, &e.MetadataStatus, &e.TransactionID, &e.TransactionOrdinal); err != nil {
			return page, err
		}
		e.Timestamp, err = time.Parse(time.RFC3339, ts)
		if err != nil {
			return page, fmt.Errorf("event %d timestamp invalid", e.ID)
		}
		page.Events = append(page.Events, e)
		positions = append(positions, pagePosition{e.SourceID, e.FilePrefix, e.FileSequence, e.EventStartPos, e.RowIndex, ts, e.Pos, e.ID})
	}
	if err := rows.Err(); err != nil {
		return page, err
	}
	if len(page.Events) > request.Size {
		page.Events = page.Events[:request.Size]
		c.After = positions[request.Size-1]
		c.Start = false
		raw, _ := json.Marshal(c)
		page.NextCursor = base64.RawURLEncoding.EncodeToString(raw)
	}
	return page, nil
}

// GetEvent reads a single ID, scoped to the selected source, with a size guard.
type EventInspection struct {
	Event       Event
	Transaction *transactions.Transaction
}

func (s *Store) GetEvent(ctx context.Context, id int64, source string) (Event, error) {
	detail, err := s.inspectEvent(ctx, id, source, false)
	return detail.Event, err
}

func (s *Store) InspectEvent(ctx context.Context, id int64, source string) (EventInspection, error) {
	return s.inspectEvent(ctx, id, source, true)
}

// Read size, row/snapshot and source transaction within one SQLite snapshot.
func (s *Store) inspectEvent(ctx context.Context, id int64, source string, withTransaction bool) (EventInspection, error) {
	if id <= 0 {
		return EventInspection{}, fmt.Errorf("event ID must be positive")
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return EventInspection{}, err
	}
	defer tx.Rollback()
	var size int64

	query := `SELECT length(CAST(COALESCE(e.before_json,'') AS BLOB))+length(CAST(COALESCE(e.after_json,'') AS BLOB)) FROM events e`
	args := []any{id}
	if source != "" {
		if err := s.RequireV1(); err != nil {
			return EventInspection{}, err
		}
		query += " JOIN binlog_files b ON b.id=e.file_id WHERE e.id=? AND b.source_id=?"
		args = append(args, source)
	} else {
		query += " WHERE e.id=?"
	}
	if err := tx.QueryRowContext(ctx, query, args...).Scan(&size); err == sql.ErrNoRows {
		return EventInspection{}, fmt.Errorf("event id %d not found in selected source; refresh list", id)
	} else if err != nil {
		return EventInspection{}, err
	}
	if size > MaxDetailBytes {
		return EventInspection{}, fmt.Errorf("event %d exceeds detail limit (8 MiB)", id)
	}
	events, err := s.queryEvents(ctx, tx, Filter{EventID: id, SourceID: source, Limit: 1})
	if err != nil {
		return EventInspection{}, err
	}
	if len(events) == 0 {
		return EventInspection{}, fmt.Errorf("event id %d not found in selected source; refresh list", id)
	}
	out := EventInspection{Event: events[0]}
	if withTransaction && out.Event.TransactionID != "" {
		t, err := loadTransaction(contextReader{ctx, tx}, out.Event.TransactionID)
		if err != nil {
			return EventInspection{}, err
		}
		out.Transaction = &t
	}
	return out, nil
}

type contextReader struct {
	ctx context.Context
	tx  *sql.Tx
}

func (r contextReader) QueryRow(q string, args ...any) *sql.Row {
	return r.tx.QueryRowContext(r.ctx, q, args...)
}
func (s *Store) TransactionInfo(ctx context.Context, id string) (transactions.Transaction, error) {
	if err := s.RequireCurrent(); err != nil {
		return transactions.Transaction{}, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return transactions.Transaction{}, err
	}
	defer tx.Rollback()
	return loadTransaction(contextReader{ctx, tx}, id)
}
