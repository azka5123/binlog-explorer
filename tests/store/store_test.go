package store_test

import (
	"binlog-explorer/rowdata"
	"binlog-explorer/store"
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// Independent fixture matching the original unversioned schema.
func legacyIndex(t *testing.T) (string, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close() })
	_, err = db.Exec(`PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;
	CREATE TABLE events (
	 id INTEGER PRIMARY KEY AUTOINCREMENT, file TEXT NOT NULL, pos INTEGER NOT NULL,
	 timestamp DATETIME NOT NULL, action TEXT NOT NULL, schema_name TEXT NOT NULL,
	 table_name TEXT NOT NULL, before_json TEXT, after_json TEXT, pk_value TEXT);
	CREATE TABLE scanned_files (file TEXT PRIMARY KEY, scanned_at DATETIME NOT NULL, event_count INTEGER NOT NULL);
	INSERT INTO events VALUES (42, 'mysql-bin.000002', 123, '2026-11-09T01:00:00Z', 'UPDATE', 'source', 'orders', '{"id":42,"value":"A"}', '{"id":42,"value":"B"}', '42');
	INSERT INTO events VALUES (91, 'mysql-bin.000010', 123, '2026-11-09T01:00:00Z', 'DELETE', 'source', 'orders', '{"id":91}', NULL, NULL);
	INSERT INTO scanned_files VALUES ('mysql-bin.000002', '2026-11-09T01:00:00Z', 1);`)
	if err != nil {
		t.Fatal(err)
	}
	return path, db
}

func openTestStore(t *testing.T, path string) *store.Store {
	t.Helper()
	st, err := store.New(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func TestMigrationPreservesLegacyAndCommittedWAL(t *testing.T) {
	path, db := legacyIndex(t)
	if info, err := os.Stat(path + "-wal"); err != nil || info.Size() == 0 {
		t.Fatalf("fixture should have committed WAL: %v", err)
	}
	st := openTestStore(t, path)
	if st.Version() != 0 {
		t.Fatal("opening legacy index must not migrate it")
	}
	before, err := st.QueryEvents(store.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.QueryOperationEvents(store.Filter{}, true); err == nil || !strings.Contains(err.Error(), "rescan") {
		t.Fatalf("legacy operation accepted: %v", err)
	}
	backup := filepath.Join(t.TempDir(), "backup with spaces.db")
	if err := st.Migrate(backup); err != nil {
		t.Fatal(err)
	}
	if st.Version() != store.SchemaVersion {
		t.Fatal("migration did not publish current schema")
	}
	after, err := st.QueryEvents(store.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("legacy rows/IDs changed: before=%+v after=%+v", before, after)
	}
	var nulls, count int
	if err := db.QueryRow("SELECT COUNT(*) FROM events WHERE id=91 AND after_json IS NULL AND pk_value IS NULL AND file_id IS NULL AND row_index IS NULL").Scan(&nulls); err != nil || nulls != 1 {
		t.Fatalf("legacy NULLs changed: %d %v", nulls, err)
	}
	if err := db.QueryRow("SELECT COUNT(*) FROM scanned_files WHERE file='mysql-bin.000002' AND event_count=1").Scan(&count); err != nil || count != 1 {
		t.Fatalf("scanned_files changed: %v", err)
	}
	old := openTestStore(t, backup)
	backedUp, err := old.QueryEvents(store.Filter{})
	if err != nil || !reflect.DeepEqual(before, backedUp) {
		t.Fatalf("backup omitted WAL data: %+v %v", backedUp, err)
	}
	if old.Version() != 0 {
		t.Fatal("backup should retain legacy schema")
	}
	if err := st.Migrate(backup); err != nil {
		t.Fatalf("second migration must be a no-op: %v", err)
	}
	var integrity string
	if err := db.QueryRow("PRAGMA integrity_check").Scan(&integrity); err != nil || integrity != "ok" {
		t.Fatal(err)
	}
	if _, err := st.QueryOperationEvents(store.Filter{EventID: 42}, false); err == nil {
		t.Fatal("migration must not invent ordering for legacy events")
	}
	if err := st.InsertEvent(store.Event{}); err == nil {
		t.Fatal("writer accepted missing ordering metadata")
	}
}

func TestMigrationFailureRollsBackDDLAndKeepsBackup(t *testing.T) {
	path, db := legacyIndex(t)
	// Conflict near the end of migration, after tables and columns are added.
	if _, err := db.Exec("CREATE INDEX idx_events_source_position ON events(pos)"); err != nil {
		t.Fatal(err)
	}
	st := openTestStore(t, path)
	backup := filepath.Join(t.TempDir(), "before-failure.db")
	if err := st.Migrate(backup); err == nil {
		t.Fatal("migration should fail on conflicting index")
	}
	var addedTables int
	if err := db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE name IN ('binlog_sources', 'binlog_files')").Scan(&addedTables); err != nil || addedTables != 0 {
		t.Fatalf("DDL was not rolled back: tables=%d err=%v", addedTables, err)
	}
	if reopened, err := store.New(path); err != nil {
		t.Fatalf("legacy schema no longer opens: %v", err)
	} else {
		reopened.Close()
	}
	var version int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 0 {
		t.Fatalf("version changed on failure: %d %v", version, err)
	}
	old := openTestStore(t, backup)
	rows, err := old.QueryEvents(store.Filter{})
	if err != nil || len(rows) != 2 {
		t.Fatalf("backup unavailable after rollback: %v", err)
	}
}

func TestMigrationRefusesExistingBackup(t *testing.T) {
	path, _ := legacyIndex(t)
	st := openTestStore(t, path)
	backup := filepath.Join(t.TempDir(), "existing.db")
	if err := os.WriteFile(backup, []byte("keep this file"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := st.Migrate(backup); err == nil {
		t.Fatal("existing backup must not be overwritten")
	}
	data, _ := os.ReadFile(backup)
	if string(data) != "keep this file" || st.Version() != 0 {
		t.Fatal("backup/schema changed")
	}
}

func TestOpeningUnsupportedAndUnrelatedDatabasesDoesNotMutate(t *testing.T) {
	for _, setup := range []string{
		"CREATE TABLE unrelated(value TEXT)",
		"CREATE TABLE unrelated(value TEXT); PRAGMA user_version=4",
	} {
		path := filepath.Join(t.TempDir(), "other.db")
		db, err := sql.Open("sqlite", path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(setup); err != nil {
			t.Fatal(err)
		}
		if st, err := store.New(path); err == nil {
			st.Close()
			t.Fatal("unrecognized database was accepted")
		}
		var count int
		if err := db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE name='events'").Scan(&count); err != nil || count != 0 {
			t.Fatalf("database was mutated: %v", err)
		}
		db.Close()
	}
}

func parsedEvent(file, key string, start, row int64) store.Event {
	return store.Event{File: file, Pos: 200, Timestamp: time.Date(2026, 11, 9, 1, 0, 0, 0, time.UTC), Action: "UPDATE", SchemaName: "s", TableName: "t",
		BeforeJSON: `{"value":"A"}`, AfterJSON: `{"value":"B"}`, PKValue: key, EventStartPos: start, RowIndex: row, RowEncodingVersion: 1, MetadataStatus: "ordered"}
}

func TestOperationOrderIgnoresInsertionTimestampAndEndPosition(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "v1.db"))
	// Simulate parallel workers completing later files first, with equal LogPos.
	if err := st.CommitFile("source", "mysql-bin.000010", []store.Event{parsedEvent("mysql-bin.000010", "C", 100, 0)}, false); err != nil {
		t.Fatal(err)
	}
	b := parsedEvent("mysql-bin.000002", "B", 100, 1)
	a := parsedEvent("mysql-bin.000002", "A", 100, 0)
	a.Timestamp = a.Timestamp.Add(time.Hour) // Wall clock is not the ordering key.
	if err := st.CommitFile("source", "mysql-bin.000002", []store.Event{b, a}, false); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		reverse bool
		want    []string
	}{{false, []string{"A", "B", "C"}}, {true, []string{"C", "B", "A"}}} {
		events, err := st.QueryOperationEvents(store.Filter{Limit: 1}, tc.reverse)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, e := range events {
			got = append(got, e.PKValue)
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("reverse=%v: got %v want %v", tc.reverse, got, tc.want)
		}
		if len(events) != 3 {
			t.Fatal("operation was silently truncated by limit")
		}
	}
	events, _ := st.QueryEvents(store.Filter{})
	selected, err := st.QueryOperationEvents(store.Filter{EventID: events[0].ID}, true)
	if err != nil || len(selected) != 1 || selected[0].ID != events[0].ID {
		t.Fatalf("ID query mismatch: %v", err)
	}
	duplicate := parsedEvent("mysql-bin.000002", "duplicate", 100, 0)
	duplicate.FileID = events[0].FileID
	if err := st.InsertEvent(duplicate); err == nil {
		t.Fatal("duplicate source/file/position/row was accepted")
	}
}

func TestSourcesAndFailedReplacementRemainIsolated(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "v1.db"))
	for _, source := range []string{"one", "two"} {
		if err := st.CommitFile(source, "mysql-bin.000001", []store.Event{parsedEvent("mysql-bin.000001", source, 100, 0)}, false); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.QueryOperationEvents(store.Filter{}, false); err == nil || !strings.Contains(err.Error(), "multiple") {
		t.Fatalf("multi-source selection accepted: %v", err)
	}
	before, err := st.QueryOperationEvents(store.Filter{SourceID: "one"}, false)
	if err != nil || len(before) != 1 {
		t.Fatal(err)
	}
	bad := parsedEvent("mysql-bin.000001", "invalid", 100, 0)
	bad.EventStartPos = 0
	if err := st.CommitFile("one", "mysql-bin.000001", []store.Event{bad}, true); err == nil {
		t.Fatal("invalid replacement was accepted")
	}
	after, err := st.QueryOperationEvents(store.Filter{SourceID: "one"}, false)
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatalf("failed replacement deleted old data: %v", err)
	}
	if scanned, err := st.FileScanned("one", "mysql-bin.000001"); err != nil || !scanned {
		t.Fatalf("status lost on replacement failure: %v", err)
	}
	if scanned, err := st.FileScanned("three", "mysql-bin.000001"); err != nil || scanned {
		t.Fatalf("status leaked between sources: %v", err)
	}
	if err := st.CommitFile("one", "binlog.000002", []store.Event{parsedEvent("binlog.000002", "other-prefix", 100, 0)}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := st.QueryOperationEvents(store.Filter{SourceID: "one"}, true); err == nil || !strings.Contains(err.Error(), "prefix") {
		t.Fatalf("mixed prefixes accepted: %v", err)
	}
}

func TestSourceIDCanonicalAndExplicit(t *testing.T) {
	dir := t.TempDir()
	link := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(dir, link); err != nil {
		t.Fatal(err)
	}
	a, err := store.SourceID(dir, "")
	if err != nil {
		t.Fatal(err)
	}
	b, err := store.SourceID(link, "")
	if err != nil || a != b {
		t.Fatalf("canonical paths differ: %s %s %v", a, b, err)
	}
	if explicit, err := store.SourceID("unused", " server-one "); err != nil || explicit != "server-one" {
		t.Fatalf("explicit source ignored: %s %v", explicit, err)
	}
	for _, name := range []string{"mysql-bin.index", "binlog.1x", "binlog.-1", "binlog.9223372036854775808", "../binlog.1"} {
		if _, _, err := store.FileSequence(name); err == nil {
			t.Fatalf("invalid filename accepted: %s", name)
		}
	}
}

func TestTimeFiltersCompareInstantsAcrossOffsets(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "time.db"))
	e := parsedEvent("binlog.000001", "utc", 100, 0)
	if err := st.CommitFile("source", e.File, []store.Event{e}, false); err != nil {
		t.Fatal(err)
	}
	local := e.Timestamp.In(time.FixedZone("WIB", 7*60*60))
	selected, err := st.QueryEvents(store.Filter{From: local, To: local})
	if err != nil || len(selected) != 1 {
		t.Fatalf("UTC event excluded by equivalent WIB filter: %+v %v", selected, err)
	}
	path, db := legacyIndex(t)
	if _, err := db.Exec("UPDATE events SET timestamp='2026-11-09T08:00:00+07:00'"); err != nil {
		t.Fatal(err)
	}
	legacy := openTestStore(t, path)
	selected, err = legacy.QueryEvents(store.Filter{From: e.Timestamp, To: e.Timestamp})
	if err != nil || len(selected) != 2 {
		t.Fatalf("legacy WIB event excluded by equivalent UTC filter: %+v %v", selected, err)
	}
}

func TestParallelFileWritesHaveStableRowOrder(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "parallel.db"))
	files := []string{"mysql-bin.000010", "mysql-bin.000002", "mysql-bin.000003", "mysql-bin.000001"}
	errors := make(chan error, len(files))
	var wg sync.WaitGroup
	for _, file := range files {
		wg.Add(1)
		go func(file string) {
			defer wg.Done()
			errors <- st.CommitFile("parallel", file, []store.Event{parsedEvent(file, "second", 100, 1), parsedEvent(file, "first", 100, 0)}, false)
		}(file)
	}
	wg.Wait()
	close(errors)
	for err := range errors {
		if err != nil {
			t.Fatal(err)
		}
	}
	events, err := st.QueryOperationEvents(store.Filter{}, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 8 {
		t.Fatalf("parallel writes lost rows: %d", len(events))
	}
	for i, sequence := range []int64{1, 1, 2, 2, 3, 3, 10, 10} {
		if events[i].FileSequence != sequence || events[i].RowIndex != int64(i%2) {
			t.Fatalf("parallel completion altered source order: %+v", events)
		}
	}
}

func TestTypedPayloadPersistsWithoutPrecisionOrByteLoss(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "typed.db"))
	row := rowdata.Row{"n": {Type: "unsigned", Value: "18446744073709551615"}, "bytes": rowdata.Binary([]byte{0xff, 0, 0xfe}), "null": {Type: "null"}}
	raw, err := rowdata.Encode(row)
	if err != nil {
		t.Fatal(err)
	}
	e := parsedEvent("binlog.000001", "exact", 100, 0)
	e.RowEncodingVersion = 2
	e.BeforeJSON = raw
	e.AfterJSON = raw
	if err := st.CommitFile("typed", e.File, []store.Event{e}, false); err != nil {
		t.Fatal(err)
	}
	selected, err := st.QueryOperationEvents(store.Filter{SourceID: "typed"}, false)
	if err != nil || len(selected) != 1 {
		t.Fatal(err)
	}
	decoded, err := rowdata.Decode(selected[0].AfterJSON, selected[0].RowEncodingVersion)
	if err != nil || !reflect.DeepEqual(row, decoded) {
		t.Fatalf("SQLite changed typed payload: %+v %v", decoded, err)
	}
	e.AfterJSON = `{"n":{"type":"unsigned","value":"-1"}}`
	if err := st.CommitFile("typed", e.File, []store.Event{e}, true); err == nil {
		t.Fatal("invalid typed payload accepted")
	}
	still, err := st.QueryOperationEvents(store.Filter{SourceID: "typed"}, false)
	if err != nil || !reflect.DeepEqual(selected, still) {
		t.Fatal("invalid payload replacement changed stored data")
	}
}
