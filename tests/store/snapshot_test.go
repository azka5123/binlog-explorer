package store_test

import (
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"binlog-explorer/metadata"
	"binlog-explorer/rowdata"
	"binlog-explorer/store"
)

func v1Fixture(t *testing.T) (string, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "v1.db")
	st, err := store.New(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CommitFile("source", "binlog.000001", []store.Event{parsedEvent("binlog.000001", "old", 20, 0)}, false); err != nil {
		t.Fatal(err)
	}
	st.Close()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	_, err = db.Exec(`DROP TABLE event_transactions; DROP TABLE transaction_file_checkpoints; DROP TABLE source_transactions; ALTER TABLE events DROP COLUMN schema_snapshot_id; ALTER TABLE events DROP COLUMN table_id;
 ALTER TABLE events DROP COLUMN before_key_json; ALTER TABLE events DROP COLUMN after_key_json;
 DROP TABLE schema_snapshots; PRAGMA user_version=1;
 UPDATE binlog_files SET next_pos=200, observed_size=200, prefix_sha256=?, header_sha256=?`, strings.Repeat("a", 64), strings.Repeat("b", 64))
	if err != nil {
		t.Fatal(err)
	}
	return path, db
}

func TestV1MigrationPreservesRowsCheckpointsAndV1Backup(t *testing.T) {
	path, _ := v1Fixture(t)
	st := openTestStore(t, path)
	if st.Version() != 1 {
		t.Fatal("opening v1 migrated automatically")
	}
	before, err := st.QueryOperationEvents(store.Filter{}, false)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := st.Checkpoint("source", "binlog.000001")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.BeginFileScan("source", "binlog.000001", false); err == nil {
		t.Fatal("v1 scan must require explicit migration")
	}
	backup := filepath.Join(t.TempDir(), "pre-v2.db")
	if err := st.Migrate(backup); err != nil {
		t.Fatal(err)
	}
	after, err := st.QueryOperationEvents(store.Filter{}, false)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("rows changed: %v", err)
	}
	newCP, err := st.Checkpoint("source", "binlog.000001")
	if err != nil || cp != newCP {
		t.Fatalf("checkpoint changed: %v", err)
	}
	old := openTestStore(t, backup)
	if old.Version() != 1 {
		t.Fatal("backup lost original version")
	}
	if err := st.Migrate(backup); err != nil {
		t.Fatal(err)
	}
}

func TestV2MigrationDDLFailureRetainsV1AndBackup(t *testing.T) {
	path, db := v1Fixture(t)
	st := openTestStore(t, path)
	// SQLite table/index names are case-insensitive. This unrelated index is
	// valid in v1, but conflicts with CREATE TABLE in the v2 transaction.
	if _, err := db.Exec("CREATE INDEX SCHEMA_SNAPSHOTS ON events(pos)"); err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(t.TempDir(), "rollback.db")
	if err := st.Migrate(backup); err == nil {
		t.Fatal("conflicting schema accepted")
	}
	var version, count int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 1 {
		t.Fatal("failed migration changed version")
	}
	if err := db.QueryRow("SELECT count(*) FROM pragma_table_info('events') WHERE name='schema_snapshot_id'").Scan(&count); err != nil || count != 0 {
		t.Fatal("failed migration left new columns")
	}
	// Backup exists even when its unrelated conflicting object prevents opening
	// it as an application index; SQLite itself must remain readable and intact.
	back, err := sql.Open("sqlite", backup)
	if err != nil {
		t.Fatal(err)
	}
	defer back.Close()
	var integrity string
	if err := back.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatal("backup is not intact")
	}
}

func snapshotEvent(t *testing.T) store.Event {
	t.Helper()
	e := parsedEvent("binlog.000001", "10", 20, 0)
	e.RowEncodingVersion = 2
	e.MetadataStatus = "verified"
	e.SnapshotOrigin = "provided"
	e.TableID = 7
	e.Snapshot = &metadata.Snapshot{Version: 1, Columns: []metadata.Column{{Name: "code", DataType: "int", ColumnType: "int", PKOrdinal: 1}}, TableMap: metadata.TableMap{Types: []byte{3}, Meta: []uint16{0}, Nullable: []byte{0}}}
	e.BeforeJSON, _ = rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "10"}})
	e.AfterJSON, _ = rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "11"}})
	e.BeforeKeyJSON, _ = metadata.KeyJSON(e.Snapshot.Columns, e.BeforeJSON, 2)
	e.AfterKeyJSON, _ = metadata.KeyJSON(e.Snapshot.Columns, e.AfterJSON, 2)
	return e
}

func TestSnapshotsAndTypedKeysRoundTripAndRollbackTogether(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshots.db")
	st := openTestStore(t, path)
	e := snapshotEvent(t)
	second := e
	second.RowIndex = 1
	if err := st.CommitFile("source", e.File, []store.Event{e, second}, false); err != nil {
		t.Fatal(err)
	}
	rows, err := st.QueryEvents(store.Filter{})
	if err != nil || len(rows) != 2 {
		t.Fatalf("snapshot query: %v", err)
	}
	if rows[0].SchemaSnapshotID <= 0 || rows[0].SchemaSnapshotID != rows[1].SchemaSnapshotID || rows[0].Snapshot != rows[1].Snapshot || !reflect.DeepEqual(rows[0].Snapshot, e.Snapshot) || rows[0].BeforeKeyJSON == rows[0].AfterKeyJSON {
		t.Fatal("snapshot/key versioning or interning lost")
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	bad := e
	bad.File = "binlog.000002"
	bad.SnapshotOrigin = "live"
	bad.MetadataStatus = "ordered"
	bad.BeforeKeyJSON = "[]"
	if err := st.CommitFile("source", bad.File, []store.Event{bad}, false); err == nil {
		t.Fatal("key mismatch accepted")
	}
	var count int
	if err := db.QueryRow("SELECT count(*) FROM schema_snapshots").Scan(&count); err != nil || count != 1 {
		t.Fatal("failed event left a snapshot")
	}
	if err := db.QueryRow("SELECT count(*) FROM binlog_files WHERE file_name='binlog.000002'").Scan(&count); err != nil || count != 0 {
		t.Fatal("failed event left a file")
	}
	if _, err := db.Exec("UPDATE schema_snapshots SET metadata_sha256=?", strings.Repeat("0", 64)); err != nil {
		t.Fatal(err)
	}
	if _, err := st.QueryEvents(store.Filter{}); err == nil {
		t.Fatal("tampered snapshot hash accepted")
	}
}

func TestFailedBatchRollsBackNewSnapshotEventsAndCheckpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "batch.db")
	st := openTestStore(t, path)
	w, err := st.BeginFileScan("source", "binlog.000001", false)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	e := snapshotEvent(t)
	first := store.ScanBatch{Events: []store.Event{e}, NextPos: 100, ObservedSize: 200, HeaderSHA256: strings.Repeat("a", 64), PrefixSHA256: strings.Repeat("b", 64)}
	if err := w.Write(first); err != nil {
		t.Fatal(err)
	}
	cp := w.Checkpoint()
	next := e
	next.EventStartPos = 100
	next.Snapshot = &metadata.Snapshot{Version: 1, Columns: append([]metadata.Column(nil), e.Snapshot.Columns...), TableMap: e.Snapshot.TableMap}
	next.Snapshot.Columns[0].ColumnType = "int(11)"
	bad := next
	bad.RowIndex = 1
	bad.AfterKeyJSON = "[]"
	second := first
	second.NextPos = 200
	second.PrefixSHA256 = strings.Repeat("c", 64)
	second.Events = []store.Event{next, bad}
	if err := w.Write(second); err == nil {
		t.Fatal("invalid batch accepted")
	}
	if w.Checkpoint() != cp {
		t.Fatal("failed batch advanced checkpoint")
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, table := range []string{"schema_snapshots", "events"} {
		var count int
		if err := db.QueryRow("SELECT count(*) FROM " + table).Scan(&count); err != nil || count != 1 {
			t.Fatalf("failed batch left %s rows: %d %v", table, count, err)
		}
	}
}

func TestSnapshotBatchSeparatesContentOriginTableAndSource(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "identities.db"))
	base := snapshotEvent(t)
	rows := []store.Event{base, base, base, base, base}
	// Equal content in a different allocation must share the persisted ID.
	copyOfSnapshot := *base.Snapshot
	rows[1].Snapshot = &copyOfSnapshot
	changed := *base.Snapshot
	changed.Columns = append([]metadata.Column(nil), base.Snapshot.Columns...)
	changed.Columns[0].ColumnType = "int(11)"
	rows[2].Snapshot = &changed
	rows[3].SnapshotOrigin = "binlog"
	rows[4].TableName = "another_table"
	for i := range rows {
		rows[i].RowIndex = int64(i)
	}
	if err := st.CommitFile("one", base.File, rows, false); err != nil {
		t.Fatal(err)
	}
	if err := st.CommitFile("two", base.File, []store.Event{base}, false); err != nil {
		t.Fatal(err)
	}
	stored, err := st.QueryEvents(store.Filter{})
	if err != nil || len(stored) != 6 {
		t.Fatalf("query: %d rows, %v", len(stored), err)
	}
	if stored[0].SchemaSnapshotID != stored[1].SchemaSnapshotID {
		t.Fatal("identical content did not share snapshot")
	}
	seen := map[int64]bool{stored[0].SchemaSnapshotID: true}
	for _, e := range stored[2:] {
		if seen[e.SchemaSnapshotID] {
			t.Fatal("different snapshot identity shared a persisted ID")
		}
		seen[e.SchemaSnapshotID] = true
	}
	// InsertBatch also accepts files from multiple sources in the same batch.
	more := []store.Event{stored[0], stored[5]}
	for i := range more {
		more[i].EventStartPos += 200
	}
	if err := st.InsertBatch(more); err != nil {
		t.Fatal(err)
	}
	for i, source := range []string{"one", "two"} {
		rows, err := st.QueryEvents(store.Filter{SourceID: source})
		if err != nil || len(rows) == 0 {
			t.Fatalf("source query: %v", err)
		}
		if rows[len(rows)-1].SchemaSnapshotID != more[i].SchemaSnapshotID {
			t.Fatal("snapshot cache crossed source boundaries within a batch")
		}
	}
}

func TestRepeatedSnapshotStillValidatesEveryRowAndID(t *testing.T) {
	for _, kind := range []string{"key", "row", "snapshot-id"} {
		t.Run(kind, func(t *testing.T) {
			st := openTestStore(t, filepath.Join(t.TempDir(), "validation.db"))
			good := snapshotEvent(t)
			bad := good
			bad.RowIndex = 1
			switch kind {
			case "key":
				bad.AfterKeyJSON = "[]"
			case "row":
				bad.AfterJSON, _ = rowdata.Encode(rowdata.Row{"wrong_column": {Type: "integer", Value: "11"}})
			case "snapshot-id":
				bad.SchemaSnapshotID = 999999
			}
			if err := st.CommitFile("source", good.File, []store.Event{good, bad}, false); err == nil {
				t.Fatal("invalid second row sharing a snapshot was accepted")
			}
			rows, err := st.QueryEvents(store.Filter{})
			if err != nil || len(rows) != 0 {
				t.Fatalf("failed batch published rows: %d, %v", len(rows), err)
			}
			// A failed batch must leave no cached ID that could poison a retry.
			if err := st.CommitFile("source", good.File, []store.Event{good}, false); err != nil {
				t.Fatal(err)
			}
			rows, err = st.QueryEvents(store.Filter{})
			if err != nil || len(rows) != 1 || rows[0].SchemaSnapshotID <= 0 {
				t.Fatalf("retry failed: %d, %v", len(rows), err)
			}
		})
	}
}

func TestSnapshotIsRecheckedBetweenBatches(t *testing.T) {
	path := filepath.Join(t.TempDir(), "recheck.db")
	st := openTestStore(t, path)
	e := snapshotEvent(t)
	if err := st.CommitFile("source", e.File, []store.Event{e}, false); err != nil {
		t.Fatal(err)
	}
	rows, err := st.QueryEvents(store.Filter{})
	if err != nil || len(rows) != 1 {
		t.Fatalf("initial rows: %d, %v", len(rows), err)
	}
	next := rows[0]
	next.RowIndex++
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("UPDATE schema_snapshots SET metadata_json = metadata_json || ' '"); err != nil {
		t.Fatal(err)
	}
	if err := st.InsertBatch([]store.Event{next}); err == nil {
		t.Fatal("snapshot changed between batches was accepted")
	}
	var count int
	if err := db.QueryRow("SELECT COUNT(*) FROM events").Scan(&count); err != nil || count != 1 {
		t.Fatalf("failed batch published an event: %d, %v", count, err)
	}
	raw, _, err := e.Snapshot.Canonical()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("UPDATE schema_snapshots SET metadata_json = ?", raw); err != nil {
		t.Fatal(err)
	}
	if err := st.InsertBatch([]store.Event{next}); err != nil {
		t.Fatalf("retry after repairing snapshot: %v", err)
	}
}
