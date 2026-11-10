package fixtures

import (
	"path/filepath"
	"testing"
	"time"

	"binlog-explorer/metadata"
	"binlog-explorer/rowdata"
	"binlog-explorer/store"
)

func KeyIndex(t *testing.T) (string, []store.Event) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "keys.db")
	st, err := store.New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	var events []store.Event
	for i, table := range []string{"compound", "single"} {
		cols := []metadata.Column{{Name: "code", DataType: "bigint", ColumnType: "bigint unsigned", PKOrdinal: 1}}
		types, meta := []byte{8}, []uint16{0}
		before := rowdata.Row{"code": {Type: "unsigned", Value: "18446744073709551615"}}
		after := rowdata.Row{"code": {Type: "unsigned", Value: "18446744073709551615"}}
		if i == 0 {
			cols = append(cols, metadata.Column{Name: "part", DataType: "varchar", ColumnType: "varchar(20)", Charset: "utf8mb4", Collation: "utf8mb4_bin", PKOrdinal: 2})
			types = append(types, 15)
			meta = append(meta, 80)
			before["part"] = rowdata.Text("A", "utf8mb4")
			after["part"] = rowdata.Text("B", "utf8mb4")
		} else {
			before["code"] = rowdata.Value{Type: "unsigned", Value: "9007199254740992"}
			after["code"] = rowdata.Value{Type: "unsigned", Value: "9007199254740993"}
		}
		cols = append(cols, metadata.Column{Name: "note", DataType: "varchar", ColumnType: "varchar(20)", Charset: "utf8mb4", Collation: "utf8mb4_bin"})
		types = append(types, 15)
		meta = append(meta, 80)
		before["note"] = rowdata.Text("unchanged 世界", "utf8mb4")
		after["note"] = before["note"]
		e := store.Event{File: "binlog.000001", Pos: uint32(100 + i*100), EventStartPos: int64(20 + i*100), Timestamp: time.Date(2026, 11, 9, 1, 0, 0, 0, time.UTC), Action: "UPDATE", SchemaName: "source", TableName: table, RowEncodingVersion: 2, MetadataStatus: "verified", SnapshotOrigin: "provided", TableID: uint64(i + 1), Snapshot: &metadata.Snapshot{Version: 1, Columns: cols, TableMap: metadata.TableMap{Types: types, Meta: meta, Nullable: []byte{0}}}}
		e.BeforeJSON, _ = rowdata.Encode(before)
		e.AfterJSON, _ = rowdata.Encode(after)
		e.BeforeKeyJSON, _ = metadata.KeyJSON(cols, e.BeforeJSON, 2)
		e.AfterKeyJSON, _ = metadata.KeyJSON(cols, e.AfterJSON, 2)
		if i == 1 {
			e.PKValue = "9007199254740993"
		}
		events = append(events, e)
	}
	if err := st.CommitFile("source", "binlog.000001", events, false); err != nil {
		t.Fatal(err)
	}
	events, err = st.QueryEvents(store.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	return path, events
}
