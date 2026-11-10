package parser_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlog-explorer/metadata"
	"binlog-explorer/parser"
	"binlog-explorer/store"
	"github.com/go-mysql-org/go-mysql/replication"
)

func historyFixture(t *testing.T) (string, []byte, metadata.Snapshot) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "binlog.000001")
	data := oneRowFile()
	writeFixture(t, path, data)
	events, err := parser.ParseFile(path, columnDB(t), "history", nil, nil)
	if err != nil || len(events) != 1 {
		t.Fatalf("fixture: %v", err)
	}
	return path, data, *events[0].Snapshot
}

func historyFile(t *testing.T, h metadata.History) *metadata.History {
	t.Helper()
	raw, err := json.Marshal(h)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "schema.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	loaded, err := metadata.LoadHistory(path)
	if err != nil {
		t.Fatal(err)
	}
	return loaded
}

func TestHistoricalSchemaDecodesOfflineAndVersionsReusedTableMap(t *testing.T) {
	path, data, snapshot := historyFixture(t)
	boundary := int64(len(data))
	data = appendBinlogEvent(data, replication.UPDATE_ROWS_EVENTv2, rowBody(1, true, 10, 11))
	writeFixture(t, path, data)
	renamed := snapshot
	renamed.Columns = append([]metadata.Column(nil), snapshot.Columns...)
	renamed.Columns[0].Name = "historic_code"
	h := historyFile(t, metadata.History{Version: 1, Entries: []metadata.HistoryEntry{
		{SourceID: "source", Schema: "s", Table: "first", From: metadata.Position{File: "binlog.000001", Pos: 4}, To: metadata.Position{File: "binlog.000001", Pos: boundary}, Snapshot: snapshot},
		{SourceID: "source", Schema: "s", Table: "first", From: metadata.Position{File: "binlog.000001", Pos: boundary}, To: metadata.Position{File: "binlog.000001", Pos: int64(len(data))}, Snapshot: renamed},
	}})
	st := scanIndex(t)
	result, err := parser.ScanFile(path, nil, "unused", map[string]string{"s": "unavailable_target"}, st, parser.ScanOptions{SourceID: "source", History: h, BatchRows: 1}, nil)
	if err != nil || result.AddedEvents != 2 {
		t.Fatalf("offline historical scan: %+v %v", result, err)
	}
	rows, err := st.QueryOperationEvents(store.Filter{}, false)
	if err != nil || len(rows) != 2 {
		t.Fatalf("historical query: %v", err)
	}
	if rows[0].MetadataStatus != "verified" || rows[0].SnapshotOrigin != "provided" || rows[0].SchemaSnapshotID == rows[1].SchemaSnapshotID || !strings.Contains(rows[1].AfterJSON, "historic_code") || rows[1].BeforeKeyJSON == rows[1].AfterKeyJSON {
		t.Fatal("historical version/key changes lost")
	}
	again, err := parser.ScanFile(path, nil, "unused", nil, st, parser.ScanOptions{SourceID: "source", History: h}, nil)
	if err != nil || !again.Unchanged || again.AddedEvents != 0 {
		t.Fatalf("historical retry: %+v %v", again, err)
	}
}

func TestHistoryRejectsOverlapsGapsAndMismatchedTableMaps(t *testing.T) {
	path, data, snapshot := historyFixture(t)
	base := metadata.HistoryEntry{SourceID: "source", Schema: "s", Table: "first", From: metadata.Position{File: "binlog.000001", Pos: 4}, To: metadata.Position{File: "binlog.000001", Pos: int64(len(data))}, Snapshot: snapshot}
	if err := (&metadata.History{Version: 1, Entries: []metadata.HistoryEntry{base, base}}).Validate(); err == nil {
		t.Fatal("overlapping ranges accepted")
	}
	for _, kind := range []string{"gap", "table-map", "nullable"} {
		t.Run(kind, func(t *testing.T) {
			e := base
			e.Snapshot.TableMap.Types = append([]byte(nil), base.Snapshot.TableMap.Types...)
			e.Snapshot.Columns = append([]metadata.Column(nil), base.Snapshot.Columns...)
			if kind == "gap" {
				e.To.Pos = 4 + replication.EventHeaderSize + 1
			}
			if kind == "table-map" {
				e.Snapshot.TableMap.Types[0] = 8
			}
			if kind == "nullable" {
				e.Snapshot.Columns[0].Nullable = true
				e.Snapshot.Columns[0].PKOrdinal = 0
			}
			h := historyFile(t, metadata.History{Version: 1, Entries: []metadata.HistoryEntry{e}})
			st := scanIndex(t)
			result, err := parser.ScanFile(path, nil, "unused", nil, st, parser.ScanOptions{SourceID: "source", History: h}, nil)
			if err == nil || result.AddedEvents != 0 {
				t.Fatalf("invalid history accepted: %+v %v", result, err)
			}
			rows, err := st.QueryEvents(store.Filter{})
			if err != nil || len(rows) != 0 {
				t.Fatal("failed history stored rows")
			}
		})
	}
}

func TestHistoricalJSONRejectsDuplicateUnknownAndMissingFields(t *testing.T) {
	_, data, snapshot := historyFixture(t)
	h := metadata.History{Version: 1, Entries: []metadata.HistoryEntry{{SourceID: "source", Schema: "s", Table: "first", From: metadata.Position{File: "binlog.000001", Pos: 4}, To: metadata.Position{File: "binlog.000001", Pos: int64(len(data))}, Snapshot: snapshot}}}
	raw, _ := json.Marshal(h)
	for _, invalid := range []string{
		strings.Replace(string(raw), `"version":1`, `"version":1,"version":1`, 1),
		strings.Replace(string(raw), `"generated":false,`, "", 1),
		strings.Replace(string(raw), `"name":"id"`, `"name":"id","password":"redacted"`, 1),
		string(raw) + `{}`,
	} {
		path := filepath.Join(t.TempDir(), "bad-schema.json")
		if err := os.WriteFile(path, []byte(invalid), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := metadata.LoadHistory(path); err == nil {
			t.Fatal("invalid historical JSON accepted")
		}
	}
}
