package store

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"time"

	"binlog-explorer/transactions"
)

// OperationGroup refers to an immutable selected array without copying rows.
type OperationGroup struct {
	Transaction transactions.Transaction
	Indexes     []int
	Partial     bool
}

func loadTransaction(tx checkpointReader, id string) (transactions.Transaction, error) {
	var t transactions.Transaction
	var endFile sql.NullString
	var endPos sql.NullInt64
	var started, ended string
	err := tx.QueryRow(`SELECT t.id,t.source_id,b.file_name,t.start_pos,z.file_name,t.end_pos,COALESCE(t.gtid,''),COALESCE(t.xid,''),t.status,t.begin_known,t.row_count,COALESCE(t.unsupported,''),COALESCE(t.started_at,''),COALESCE(t.ended_at,'') FROM source_transactions t JOIN binlog_files b ON b.id=t.start_file_id AND b.source_id=t.source_id LEFT JOIN binlog_files z ON z.id=t.end_file_id AND z.source_id=t.source_id WHERE t.id=?`, id).Scan(&t.ID, &t.SourceID, &t.Start.File, &t.Start.Pos, &endFile, &endPos, &t.GTID, &t.XID, &t.Status, &t.BeginKnown, &t.RowCount, &t.Unsupported, &started, &ended)
	if err != nil {
		return t, err
	}
	if endFile.Valid != endPos.Valid {
		return t, fmt.Errorf("invalid source transaction end")
	}
	if endFile.Valid {
		t.End = &transactions.Position{File: endFile.String, Pos: endPos.Int64}
	}
	if started != "" {
		t.StartedAt, err = time.Parse(time.RFC3339, started)
		if err != nil {
			return t, err
		}
	}
	if ended != "" {
		t.EndedAt, err = time.Parse(time.RFC3339, ended)
		if err != nil {
			return t, err
		}
	}
	return t, t.Validate()
}

// PlanOperation checks selected IDs against persisted membership in a single
// read snapshot, including rows outside the filter. It never infers boundaries.
func (s *Store) PlanOperation(count int, eventAt func(int) Event, allowPartial bool) ([]OperationGroup, error) {
	return s.PlanOperationContext(context.Background(), count, eventAt, allowPartial)
}

func (s *Store) PlanOperationContext(ctx context.Context, count int, eventAt func(int) Event, allowPartial bool) ([]OperationGroup, error) {
	if err := s.RequireCurrent(); err != nil {
		return nil, err
	}
	if count < 0 || eventAt == nil {
		return nil, fmt.Errorf("invalid operation selection")
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var groups []OperationGroup
	byID := map[string]int{}
	seen := map[int64]bool{}
	source := ""
	for i := 0; i < count; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		e := eventAt(i)
		if e.TransactionID == "" {
			return nil, fmt.Errorf("event %d has no source transaction boundaries; rescan into a new --index (list/legacy preview remain available)", e.ID)
		}
		if seen[e.ID] {
			return nil, fmt.Errorf("duplicate event selection")
		}
		seen[e.ID] = true
		if source == "" {
			source = e.SourceID
		} else if source != e.SourceID {
			return nil, fmt.Errorf("select one source with --source-id")
		}
		var id, file, sid string
		var ordinal, start, row int64
		if err := tx.QueryRowContext(ctx, `SELECT et.transaction_id,et.ordinal,b.source_id,b.file_name,e.event_start_pos,e.row_index FROM event_transactions et JOIN events e ON e.id=et.event_id JOIN binlog_files b ON b.id=e.file_id WHERE et.event_id=?`, e.ID).Scan(&id, &ordinal, &sid, &file, &start, &row); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("selected event %d disappeared; preview again", e.ID)
		}
		if id != e.TransactionID || ordinal != e.TransactionOrdinal || sid != e.SourceID || file != e.File || start != e.EventStartPos || row != e.RowIndex {
			return nil, fmt.Errorf("selected event %d membership changed; preview again", e.ID)
		}
		j, ok := byID[id]
		if !ok {
			t, err := loadTransaction(contextReader{ctx, tx}, id)
			if err != nil {
				return nil, err
			}
			if t.Status != transactions.Committed || !t.BeginKnown || t.Unsupported != "" {
				return nil, fmt.Errorf("transaction %s is %s (unsupported=%s); complete committed supported boundaries are required", id, t.Status, t.Unsupported)
			}
			var n, min, max int64
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*),COALESCE(MIN(ordinal),-1),COALESCE(MAX(ordinal),-1) FROM event_transactions WHERE transaction_id=?`, id).Scan(&n, &min, &max); err != nil {
				return nil, err
			}
			if n != t.RowCount || min != 0 || max != n-1 {
				return nil, fmt.Errorf("transaction %s has incomplete stored membership; rescan", id)
			}
			j = len(groups)
			byID[id] = j
			groups = append(groups, OperationGroup{Transaction: t})
		}
		t := groups[j].Transaction
		p := transactions.Position{File: e.File, Pos: e.EventStartPos}
		a, x := transactions.Compare(t.Start, p)
		b, y := transactions.Compare(p, *t.End)
		if x != nil || y != nil || a > 0 || b >= 0 || sid != t.SourceID || ordinal < 0 || ordinal >= t.RowCount {
			return nil, fmt.Errorf("event %d lies outside transaction", e.ID)
		}
		groups[j].Indexes = append(groups[j].Indexes, i)
	}
	for i := range groups {
		g := &groups[i]
		sort.Slice(g.Indexes, func(a, b int) bool {
			return eventAt(g.Indexes[a]).TransactionOrdinal < eventAt(g.Indexes[b]).TransactionOrdinal
		})
		g.Partial = int64(len(g.Indexes)) != g.Transaction.RowCount
		if g.Partial && !allowPartial {
			return nil, fmt.Errorf("filter cuts transaction %s: selected %d/%d rows; use --allow-partial-transactions explicitly", g.Transaction.ID, len(g.Indexes), g.Transaction.RowCount)
		}
	}
	sort.Slice(groups, func(i, j int) bool {
		n, _ := transactions.Compare(groups[i].Transaction.Start, groups[j].Transaction.Start)
		return n < 0
	})
	for i := 1; i < len(groups); i++ {
		n, err := transactions.Compare(groups[i-1].Transaction.Start, groups[i].Transaction.Start)
		if err != nil || n >= 0 {
			return nil, fmt.Errorf("incompatible source transaction ordering")
		}
	}
	return groups, nil
}
