// Package fixtures builds small synthetic indexes for command/UI regression.
package fixtures

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"binlog-explorer/rowdata"
	"binlog-explorer/store"
	"binlog-explorer/transactions"
	"github.com/go-mysql-org/go-mysql/replication"
)

func TransactionIndex(t *testing.T, closing string) (string, []store.Event) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "transactions.db")
	st, err := store.New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	w, err := st.BeginFileScan("source", "binlog.000001", false)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	tracker, err := w.TransactionTracker()
	if err != nil {
		t.Fatal(err)
	}
	image := func(note string) string {
		raw, err := rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "1"}, "note": {Type: "integer", Value: note}})
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	var updated []transactions.Transaction
	var events []store.Event
	pos := int64(4)
	feed := func(kind replication.EventType, event replication.Event, count int64) transactions.Observation {
		out, err := tracker.Feed(transactions.Position{File: "binlog.000001", Pos: pos}, &replication.BinlogEvent{Header: &replication.EventHeader{EventSize: 19, EventType: kind, Timestamp: 1794186000}, Event: event}, count)
		if err != nil {
			t.Fatal(err)
		}
		pos += 19
		updated = append(updated, out.Closed...)
		return out
	}
	feed(replication.QUERY_EVENT, &replication.QueryEvent{Query: []byte("BEGIN")}, 0)
	for i, notes := range [][2]string{{"10", "20"}, {"20", "30"}} {
		start := pos
		out := feed(replication.UPDATE_ROWS_EVENTv2, &replication.RowsEvent{}, 1)
		events = append(events, store.Event{File: "binlog.000001", Pos: uint32(pos), Timestamp: time.Date(2026, 11, 9, 1, 0, 0, 0, time.UTC), Action: "UPDATE", SchemaName: "s", TableName: "t", BeforeJSON: image(notes[0]), AfterJSON: image(notes[1]), EventStartPos: start, RowIndex: 0, RowEncodingVersion: 2, MetadataStatus: "ordered", TransactionID: out.Assignment.TransactionID, TransactionOrdinal: int64(i)})
	}
	if closing != "" {
		feed(replication.QUERY_EVENT, &replication.QueryEvent{Query: []byte(closing)}, 0)
	}
	if active := tracker.State().Active; active != nil {
		updated = append(updated, *active)
	}
	batch := store.ScanBatch{Events: events, NextPos: pos, ObservedSize: pos, PrefixSHA256: strings.Repeat("a", 64), HeaderSHA256: strings.Repeat("b", 64), Transactions: &store.TransactionBatch{State: tracker.State(), Updated: updated}}
	if err := w.Write(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	events, err = st.QueryEvents(store.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	return path, events
}
