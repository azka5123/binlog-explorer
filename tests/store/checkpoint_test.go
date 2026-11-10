package store_test

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"binlog-explorer/store"
)

func checkpointBatch(end int64, events ...store.Event) store.ScanBatch {
	return store.ScanBatch{Events: events, NextPos: end, ObservedSize: end,
		PrefixSHA256: strings.Repeat("a", 64), HeaderSHA256: strings.Repeat("b", 64)}
}

func TestCheckpointBatchRollbackAndStaleWriterDeduplication(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "checkpoint.db"))
	first, err := st.BeginFileScan("source", "binlog.000001", false)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	stale, err := st.BeginFileScan("source", "binlog.000001", false)
	if err != nil {
		t.Fatal(err)
	}
	defer stale.Close()
	e := parsedEvent("binlog.000001", "one", 4, 0)
	if err := first.Write(checkpointBatch(100, e)); err != nil {
		t.Fatal(err)
	}
	if err := stale.Write(checkpointBatch(100, e)); err == nil || !strings.Contains(err.Error(), "checkpoint changed") {
		t.Fatalf("stale writer accepted: %v", err)
	}
	cp, err := st.Checkpoint("source", e.File)
	if err != nil || cp.NextPos != 100 || cp.EventCount != 1 {
		t.Fatalf("checkpoint: %+v %v", cp, err)
	}
	before, _ := st.QueryEvents(store.Filter{})
	duplicate := parsedEvent(e.File, "two", 100, 0)
	if err := first.Write(checkpointBatch(200, duplicate, duplicate)); err == nil {
		t.Fatal("duplicate row identity accepted")
	}
	bad := duplicate
	bad.MetadataStatus = "legacy"
	if err := first.Write(checkpointBatch(200, duplicate, bad)); err == nil {
		t.Fatal("invalid batch accepted")
	}
	after, _ := st.QueryEvents(store.Filter{})
	afterCP, _ := st.Checkpoint("source", e.File)
	if !reflect.DeepEqual(before, after) || cp != afterCP {
		t.Fatal("failed batch inserted rows or advanced checkpoint")
	}
	if err := first.Write(checkpointBatch(200, duplicate)); err != nil {
		t.Fatalf("retry after rolled-back batch: %v", err)
	}
	if err := first.Finish(); err != nil {
		t.Fatal(err)
	}
	after, _ = st.QueryEvents(store.Filter{})
	afterCP, _ = st.Checkpoint("source", e.File)
	if len(after) != 2 || after[0].ID != before[0].ID || afterCP.EventCount != 2 || afterCP.NextPos != 200 {
		t.Fatal("retry lost or duplicated rows")
	}
}

func TestClearCheckpointErrorsRollbackAndOlderIndexNeedsRescan(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "clear.db"))
	e := parsedEvent("binlog.000001", "old", 4, 0)
	if err := st.CommitFile("source", e.File, []store.Event{e}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := st.BeginFileScan("source", e.File, false); err == nil || !strings.Contains(err.Error(), "--clear") {
		t.Fatalf("older whole-file scan silently skipped: %v", err)
	}
	before, _ := st.QueryEvents(store.Filter{})
	cp, _ := st.Checkpoint("source", e.File)
	clear, err := st.BeginFileScan("source", e.File, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := clear.Write(checkpointBatch(100, e)); err != nil {
		t.Fatal(err)
	}
	invalid := checkpointBatch(200)
	invalid.PrefixSHA256 = "invalid"
	if err := clear.Write(invalid); err == nil {
		t.Fatal("invalid hash accepted")
	}
	if err := clear.Finish(); err == nil {
		t.Fatal("failed clear transaction could still commit")
	}
	after, _ := st.QueryEvents(store.Filter{})
	afterCP, _ := st.Checkpoint("source", e.File)
	if !reflect.DeepEqual(before, after) || cp != afterCP {
		t.Fatal("clear error changed old rows/checkpoint")
	}
	clear, err = st.BeginFileScan("source", e.File, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := clear.Finish(); err == nil {
		t.Fatal("clear without any checkpoint accepted")
	}
	after, _ = st.QueryEvents(store.Filter{})
	if !reflect.DeepEqual(before, after) {
		t.Fatal("empty clear deleted old events")
	}
}

func TestCheckpointRejectsRegressionAndAlternateFileIdentity(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "identity.db"))
	w, err := st.BeginFileScan("source", "binlog.000001", false)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if err := w.Write(checkpointBatch(100, parsedEvent("binlog.000001", "one", 4, 0))); err != nil {
		t.Fatal(err)
	}
	for _, batch := range []store.ScanBatch{
		checkpointBatch(99),
		{NextPos: 100, ObservedSize: 100, PrefixSHA256: strings.Repeat("c", 64), HeaderSHA256: strings.Repeat("b", 64)},
		checkpointBatch(200, parsedEvent("binlog.000001", "old", 4, 0)),
	} {
		if err := w.Write(batch); err == nil {
			t.Fatal("regressing or inconsistent checkpoint accepted")
		}
	}
	alias, err := st.BeginFileScan("source", "binlog.1", false)
	if err != nil {
		t.Fatal(err)
	}
	defer alias.Close()
	if err := alias.Write(checkpointBatch(4)); err == nil {
		t.Fatal("alternate filename with the same sequence created a second identity")
	}
	cp, _ := st.Checkpoint("source", "binlog.000001")
	if cp.EventCount != 1 || cp.NextPos != 100 {
		t.Fatal("identity conflict changed the original file")
	}
}
