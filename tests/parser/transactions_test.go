package parser_test

import (
	"encoding/binary"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"binlog-explorer/executor"
	"binlog-explorer/operations"
	"binlog-explorer/parser"
	"binlog-explorer/store"
	"github.com/go-mysql-org/go-mysql/replication"
)

func sourceQuery(data []byte, query string) []byte {
	body := make([]byte, 14) // thread/elapsed/schema length/error/status length + schema NUL
	return appendBinlogEvent(data, replication.QUERY_EVENT, append(body, []byte(query)...))
}
func sourceCommit(data []byte) []byte {
	body := make([]byte, 8)
	binary.LittleEndian.PutUint64(body, 7)
	return appendBinlogEvent(data, replication.XID_EVENT, body)
}
func transactionPrefix() []byte {
	data := appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, formatBody())
	data = sourceQuery(data, "BEGIN")
	data = appendBinlogEvent(data, replication.TABLE_MAP_EVENT, tableBody(1, "first"))
	return appendBinlogEvent(data, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, 10))
}

func TestSourceTransactionScanResumeOrdinalPlanningAndExport(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	path := filepath.Join(t.TempDir(), "binlog.000001")
	prefix := transactionPrefix()
	writeFixture(t, path, prefix)
	opts := parser.ScanOptions{SourceID: "one", BatchRows: 1}
	if _, err := parser.ScanFile(path, db, "transactions", nil, st, opts, nil); err != nil {
		t.Fatal(err)
	}
	old, err := st.QueryEvents(store.Filter{})
	if err != nil || len(old) != 1 {
		t.Fatal(err)
	}
	if _, err := st.PlanOperation(1, func(i int) store.Event { return old[i] }, true); err == nil {
		t.Fatal("open transaction executed with partial opt-in")
	}
	data := appendBinlogEvent(append([]byte(nil), prefix...), replication.UPDATE_ROWS_EVENTv2, rowBody(1, true, 10, 11, 11, 12))
	data = sourceCommit(data)
	writeFixture(t, path, data)
	r, err := parser.ScanFile(path, db, "transactions", nil, st, opts, nil)
	if err != nil || r.AddedEvents != 2 {
		t.Fatalf("resume: %+v %v", r, err)
	}
	rows, err := st.QueryEvents(store.Filter{})
	if err != nil || len(rows) != 3 || !reflect.DeepEqual(rows[0], old[0]) {
		t.Fatalf("rows changed: %+v %v", rows, err)
	}
	for i, e := range rows {
		if e.TransactionID != rows[0].TransactionID || e.TransactionOrdinal != int64(i) {
			t.Fatal("logical UPDATE ordinal differs")
		}
	}
	options := executor.Options{}
	groups, err := operations.Prepare(st, len(rows), func(i int) store.Event { return rows[i] }, options)
	if err != nil || len(groups) != 1 || groups[0].Transaction.RowCount != 3 {
		t.Fatalf("plan: %+v %v", groups, err)
	}
	if _, err := operations.Prepare(st, 1, func(i int) store.Event { return rows[1] }, options); err == nil {
		t.Fatal("filter cut accepted")
	}
	options.AllowPartialTransactions = true
	partial, err := operations.Prepare(st, 1, func(i int) store.Event { return rows[1] }, options)
	if err != nil || !partial[0].Partial {
		t.Fatal(err)
	}
	var sql strings.Builder
	options.Reverse = true
	if err := operations.WriteSQL(&sql, groups, options); err != nil {
		t.Fatal(err)
	}
	out := sql.String()
	if strings.Count(out, "START TRANSACTION;") != 1 || strings.Count(out, "COMMIT;") != 1 || strings.Index(out, "event:3") > strings.Index(out, "event:2") || strings.Contains(out, "IGNORE") || strings.Contains(out, "foreign_key_checks=0") {
		t.Fatalf("undo export: %s", out)
	}
	if r, err := parser.ScanFile(path, nil, "no-metadata", nil, st, opts, nil); err != nil || !r.Unchanged {
		t.Fatalf("retry: %+v %v", r, err)
	}
}

func TestCrossFileTransactionCommitAndMissingBoundaryRejection(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	dir := t.TempDir()
	first := filepath.Join(dir, "binlog.000001")
	second := filepath.Join(dir, "binlog.000002")
	writeFixture(t, first, transactionPrefix())
	opts := parser.ScanOptions{SourceID: "one", BatchRows: 1}
	if _, err := parser.ScanFile(first, db, "cross-file", nil, st, opts, nil); err != nil {
		t.Fatal(err)
	}
	data := appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, formatBody())
	data = appendBinlogEvent(data, replication.TABLE_MAP_EVENT, tableBody(1, "first"))
	data = appendBinlogEvent(data, replication.UPDATE_ROWS_EVENTv2, rowBody(1, true, 10, 11))
	data = sourceCommit(data)
	writeFixture(t, second, replication.BinLogFileHeader)
	if pending, err := parser.ScanFile(second, db, "cross-file", nil, st, opts, nil); err != nil || !pending.Pending {
		t.Fatalf("pending successor: %+v %v", pending, err)
	}
	writeFixture(t, second, data)
	if _, err := parser.ScanFile(second, db, "cross-file", nil, st, opts, nil); err != nil {
		t.Fatal(err)
	}
	rows, err := st.QueryEvents(store.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	plan, err := st.PlanOperation(len(rows), func(i int) store.Event { return rows[i] }, false)
	if err != nil || len(plan) != 1 || plan[0].Transaction.End.File != "binlog.000002" {
		t.Fatalf("cross-file: %+v %v", plan, err)
	}
	opts.Clear = true
	if _, err := parser.ScanFile(second, db, "cross-file", nil, st, opts, nil); err == nil {
		t.Fatal("cross-file clear accepted")
	}
	// A fresh source ending at XID without BEGIN remains unknown.
	opts.SourceID = "missing"
	opts.Clear = false
	writeFixture(t, filepath.Join(dir, "binlog.000003"), sourceCommit(oneRowFile()))
	if _, err := parser.ScanFile(filepath.Join(dir, "binlog.000003"), db, "missing", nil, st, opts, nil); err != nil {
		t.Fatal(err)
	}
	unknown, err := st.QueryEvents(store.Filter{SourceID: "missing"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.PlanOperation(len(unknown), func(i int) store.Event { return unknown[i] }, true); err == nil {
		t.Fatal("XID manufactured a complete beginning")
	}
}

func TestTransactionGapAndStalePredecessorRejectPublishing(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	dir := t.TempDir()
	first := filepath.Join(dir, "binlog.000001")
	later := filepath.Join(dir, "binlog.000003")
	writeFixture(t, first, transactionPrefix())
	writeFixture(t, later, sourceCommit(oneRowFile()))
	opts := parser.ScanOptions{SourceID: "one", BatchRows: 1}
	if _, err := parser.ScanFile(first, db, "gap", nil, st, opts, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := parser.ScanFile(later, db, "gap", nil, st, opts, nil); err == nil {
		t.Fatal("active transaction crossed missing file")
	}
	rows, _ := st.QueryEvents(store.Filter{})
	if len(rows) != 1 {
		t.Fatal("failed gap scan published rows")
	}
}
