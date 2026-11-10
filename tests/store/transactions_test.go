package store_test

import (
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"binlog-explorer/store"
	"binlog-explorer/transactions"
	"github.com/go-mysql-org/go-mysql/replication"
)

func trackedBatch(t *testing.T, tr *transactions.Tracker, file string) store.ScanBatch {
	t.Helper()
	var closed []transactions.Transaction
	for i, event := range []replication.Event{&replication.QueryEvent{Query: []byte("BEGIN")}, &replication.RowsEvent{}, &replication.XIDEvent{XID: 7}} {
		kind := replication.QUERY_EVENT
		var count int64
		if i == 1 {
			kind = replication.WRITE_ROWS_EVENTv2
			count = 2
		}
		if i == 2 {
			kind = replication.XID_EVENT
		}
		obs, err := tr.Feed(transactions.Position{File: file, Pos: 4 + int64(i)*19}, &replication.BinlogEvent{Header: &replication.EventHeader{EventType: kind, EventSize: 19}, Event: event}, count)
		if err != nil {
			t.Fatal(err)
		}
		closed = append(closed, obs.Closed...)
	}
	events := []store.Event{parsedEvent(file, "one", 23, 0), parsedEvent(file, "two", 23, 1)}
	for i := range events {
		events[i].TransactionID = closed[len(closed)-1].ID
		events[i].TransactionOrdinal = int64(i)
	}
	batch := checkpointBatch(61, events...)
	batch.Transactions = &store.TransactionBatch{State: tr.State(), Updated: closed}
	return batch
}

func TestV2MigrationIsExplicitAndPreservesIDsSnapshotsCheckpointAndBackup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v2.db")
	st := openTestStore(t, path)
	if err := st.CommitFile("source", "binlog.000001", []store.Event{snapshotEvent(t)}, false); err != nil {
		t.Fatal(err)
	}
	before, err := st.QueryEvents(store.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	st.Close()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`DROP TABLE event_transactions;DROP TABLE transaction_file_checkpoints;DROP TABLE source_transactions;PRAGMA user_version=2; UPDATE binlog_files SET next_pos=200,observed_size=200,prefix_sha256=?,header_sha256=?`, strings.Repeat("a", 64), strings.Repeat("b", 64)); err != nil {
		t.Fatal(err)
	}
	st = openTestStore(t, path)
	if st.Version() != 2 {
		t.Fatal("automatic v2 migration")
	}
	cp, err := st.Checkpoint("source", "binlog.000001")
	if err != nil {
		t.Fatal(err)
	}
	if err := st.RequireCurrent(); err == nil {
		t.Fatal("v2 writer accepted")
	}
	backup := filepath.Join(t.TempDir(), "pre-v3.db")
	if err := st.Migrate(backup); err != nil {
		t.Fatal(err)
	}
	after, err := st.QueryEvents(store.Filter{})
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("migration changed rows/snapshots: %v", err)
	}
	got, _ := st.Checkpoint("source", "binlog.000001")
	if cp != got {
		t.Fatal("migration changed checkpoint")
	}
	if old := openTestStore(t, backup); old.Version() != 2 {
		t.Fatal("backup version changed")
	}
	if _, err := st.PlanOperation(len(after), func(i int) store.Event { return after[i] }, true); err == nil {
		t.Fatal("migration invented transaction membership")
	}
}

func TestV3DDLFailureRollsBackAndKeepsV2Backup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v2.db")
	st := openTestStore(t, path)
	st.Close()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`DROP TABLE event_transactions;DROP TABLE transaction_file_checkpoints;DROP TABLE source_transactions;PRAGMA user_version=2; CREATE INDEX SOURCE_TRANSACTIONS ON events(pos)`); err != nil {
		t.Fatal(err)
	}
	st = openTestStore(t, path)
	backup := filepath.Join(t.TempDir(), "backup.db")
	if err := st.Migrate(backup); err == nil {
		t.Fatal("conflicting v3 DDL accepted")
	}
	var version, n int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 2 {
		t.Fatal("failed upgrade changed version")
	}
	if err := db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='event_transactions'").Scan(&n); err != nil || n != 0 {
		t.Fatal("partial DDL left behind")
	}
	back, err := sql.Open("sqlite", backup)
	if err != nil {
		t.Fatal(err)
	}
	defer back.Close()
	if err := back.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 2 {
		t.Fatal("backup did not preserve v2")
	}
}

func TestTransactionMembershipFailureRollsBackEventsCountsAndBothCheckpoints(t *testing.T) {
	path := filepath.Join(t.TempDir(), "atomic.db")
	st := openTestStore(t, path)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TRIGGER fail_membership BEFORE INSERT ON event_transactions BEGIN SELECT RAISE(ABORT,'fixture'); END`); err != nil {
		t.Fatal(err)
	}
	w, err := st.BeginFileScan("source", "binlog.000001", false)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	tr, err := w.TransactionTracker()
	if err != nil {
		t.Fatal(err)
	}
	batch := trackedBatch(t, tr, "binlog.000001")
	if err := w.Write(batch); err == nil {
		t.Fatal("membership trigger accepted")
	}
	for _, table := range []string{"events", "source_transactions", "event_transactions", "binlog_files", "transaction_file_checkpoints"} {
		var n int
		if err := db.QueryRow("SELECT COUNT(*) FROM " + table).Scan(&n); err != nil || n != 0 {
			t.Fatalf("partial %s persisted: %d %v", table, n, err)
		}
	}
	if _, err := db.Exec("DROP TRIGGER fail_membership"); err != nil {
		t.Fatal(err)
	}
	if err := w.Write(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Finish(); err != nil {
		t.Fatal(err)
	}
	rows, err := st.QueryEvents(store.Filter{})
	if err != nil || len(rows) != 2 {
		t.Fatal(err)
	}
	if _, err := st.PlanOperation(2, func(i int) store.Event { return rows[i] }, false); err != nil {
		t.Fatal(err)
	}
	// Missing one stored member is detected even if partial selection was allowed.
	if _, err := db.Exec("DELETE FROM event_transactions WHERE event_id=?", rows[1].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := st.PlanOperation(1, func(i int) store.Event { return rows[i] }, true); err == nil {
		t.Fatal("corrupt stored membership accepted")
	}
}

func TestStalePredecessorAndTamperedStateCannotPublishNextFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.db")
	st := openTestStore(t, path)
	first, err := st.BeginFileScan("source", "binlog.000001", false)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	tr, err := first.TransactionTracker()
	if err != nil {
		t.Fatal(err)
	}
	if err := first.Write(trackedBatch(t, tr, "binlog.000001")); err != nil {
		t.Fatal(err)
	}
	next, err := st.BeginFileScan("source", "binlog.000002", false)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	nextTracker, err := next.TransactionTracker()
	if err != nil {
		t.Fatal(err)
	}
	nextBatch := trackedBatch(t, nextTracker, "binlog.000002")
	// File 1 advances after file 2 read its predecessor, before file 2 publishes.
	_, err = tr.Feed(transactions.Position{File: "binlog.000001", Pos: 61}, &replication.BinlogEvent{Header: &replication.EventHeader{EventSize: 19, EventType: replication.QUERY_EVENT}, Event: &replication.QueryEvent{Query: []byte("BEGIN")}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	advance := checkpointBatch(80)
	advance.Transactions = &store.TransactionBatch{State: tr.State(), Updated: []transactions.Transaction{*tr.State().Active}}
	if err := first.Write(advance); err != nil {
		t.Fatal(err)
	}
	if err := next.Write(nextBatch); err == nil || !strings.Contains(err.Error(), "preceding") {
		t.Fatalf("stale predecessor accepted: %v", err)
	}
	rows, _ := st.QueryEvents(store.Filter{})
	if len(rows) != 2 {
		t.Fatal("stale file inserted rows")
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("UPDATE transaction_file_checkpoints SET state_json='{}'"); err != nil {
		t.Fatal(err)
	}
	retry, err := st.BeginFileScan("source", "binlog.000001", false)
	if err != nil {
		t.Fatal(err)
	}
	defer retry.Close()
	if _, err := retry.TransactionTracker(); err == nil {
		t.Fatal("tampered checkpoint accepted")
	}
}
