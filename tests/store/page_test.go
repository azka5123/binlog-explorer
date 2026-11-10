package store_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"binlog-explorer/metadata"
	"binlog-explorer/rowdata"
	"binlog-explorer/store"
)

func TestCursorPagesUseSourceOrderExcludeNewInsertsAndReadOnlySummaries(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "pages.db"))
	for _, file := range []string{"binlog.000010", "binlog.000001", "binlog.000002"} {
		if err := st.CommitFile("one", file, []store.Event{parsedEvent(file, "a", 20, 0), parsedEvent(file, "b", 20, 1)}, false); err != nil {
			t.Fatal(err)
		}
	}
	f := store.Filter{SourceID: "one"}
	all, err := st.QueryEvents(f)
	if err != nil {
		t.Fatal(err)
	}
	page, err := st.QueryPage(context.Background(), f, store.PageRequest{Size: 2})
	if err != nil || len(page.Events) != 2 || page.NextCursor == "" {
		t.Fatalf("first page: %+v %v", page, err)
	}
	firstCursor := page.Cursor
	cursor := page.NextCursor
	water := page.HighWaterID
	// A later insert with an earlier physical position must wait for refresh.
	if err := st.CommitFile("one", "binlog.000000", []store.Event{parsedEvent("binlog.000000", "new", 20, 0)}, false); err != nil {
		t.Fatal(err)
	}
	got := []int64{}
	for _, e := range page.Events {
		got = append(got, e.ID)
		if e.BeforeJSON != "" || e.Snapshot != nil || e.AfterJSON != "" {
			t.Fatal("summary loaded row images")
		}
	}
	for cursor != "" {
		page, err = st.QueryPage(context.Background(), f, store.PageRequest{Size: 2, Cursor: cursor})
		if err != nil {
			t.Fatal(err)
		}
		if page.HighWaterID != water {
			t.Fatal("high-water changed")
		}
		for _, e := range page.Events {
			got = append(got, e.ID)
		}
		cursor = page.NextCursor
	}
	reloaded, err := st.QueryPage(context.Background(), f, store.PageRequest{Size: 2, Cursor: firstCursor})
	if err != nil || reloaded.HighWaterID != water || reloaded.Events[0].File != "binlog.000001" {
		t.Fatalf("first-page cursor refreshed watermark: %+v %v", reloaded, err)
	}
	want := []int64{}
	for _, e := range all {
		want = append(want, e.ID)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("skipped/duplicated source order: %v %v", got, want)
	}
	refreshed, err := st.QueryPage(context.Background(), f, store.PageRequest{Size: 2})
	if err != nil || refreshed.Events[0].File != "binlog.000000" {
		t.Fatal("refresh did not include new event")
	}
	one, err := st.GetEvent(context.Background(), all[0].ID, "one")
	if err != nil || !reflect.DeepEqual(one, all[0]) {
		t.Fatalf("detail differs: %v", err)
	}
	if _, err := st.GetEvent(context.Background(), one.ID, "other"); err == nil {
		t.Fatal("detail ignored source")
	}
	if _, err := st.QueryPage(context.Background(), store.Filter{SourceID: "other"}, store.PageRequest{Cursor: refreshed.NextCursor}); err == nil {
		t.Fatal("cursor ignored changed filter")
	}
	other := openTestStore(t, filepath.Join(t.TempDir(), "other.db"))
	if _, err := other.QueryPage(context.Background(), f, store.PageRequest{Cursor: refreshed.NextCursor}); err == nil {
		t.Fatal("cursor accepted on other index")
	}
	for _, request := range []store.PageRequest{{Size: -1}, {Size: 201}, {Cursor: "invalid!"}} {
		if _, err := st.QueryPage(context.Background(), f, request); err == nil {
			t.Fatal("invalid pagination accepted")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := st.QueryPage(ctx, f, store.PageRequest{}); err == nil {
		t.Fatal("cancelled query completed")
	}
}

func compositeKeyEvent(t *testing.T) store.Event {
	t.Helper()
	e := snapshotEvent(t)
	e.Snapshot = &metadata.Snapshot{Version: 1, Columns: []metadata.Column{
		{Name: "code", DataType: "int", ColumnType: "int", PKOrdinal: 2},
		{Name: "tenant", DataType: "bigint", ColumnType: "bigint unsigned", PKOrdinal: 1},
		{Name: "note", DataType: "varchar", ColumnType: "varchar(20)", Charset: "utf8mb4", Collation: "utf8mb4_bin"},
	}, TableMap: metadata.TableMap{Types: []byte{3, 8, 15}, Meta: []uint16{0, 0, 80}, Nullable: []byte{0}}}
	e.BeforeJSON, _ = rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "10"}, "tenant": {Type: "unsigned", Value: "18446744073709551615"}, "note": rowdata.Text("before", "utf8mb4")})
	e.AfterJSON, _ = rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "11"}, "tenant": {Type: "unsigned", Value: "18446744073709551615"}, "note": rowdata.Text("after", "utf8mb4")})
	e.BeforeKeyJSON, _ = metadata.KeyJSON(e.Snapshot.Columns, e.BeforeJSON, 2)
	e.AfterKeyJSON, _ = metadata.KeyJSON(e.Snapshot.Columns, e.AfterJSON, 2)
	return e
}

func TestTypedKeyFilterMatchesWholeBeforeOrAfterCompositeAndScalar(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "keys.db"))
	e := compositeKeyEvent(t)
	single := snapshotEvent(t)
	single.RowIndex = 1
	single.TableName = "single"
	if err := st.CommitFile("source", e.File, []store.Event{e, single}, false); err != nil {
		t.Fatal(err)
	}
	for _, code := range []string{"10", "11"} {
		key := `{"code":{"type":"integer","value":"` + code + `"},"tenant":{"type":"unsigned","value":"18446744073709551615"}}`
		f := store.Filter{Key: key}
		rows, err := st.QueryEvents(f)
		if err != nil || len(rows) != 1 || rows[0].RowIndex != 0 {
			t.Fatalf("key search: %d %v", len(rows), err)
		}
		page, err := st.QueryPage(context.Background(), f, store.PageRequest{})
		if err != nil || len(page.Events) != 1 {
			t.Fatalf("paged key differs: %+v %v", page, err)
		}
	}
	for _, f := range []store.Filter{{PK: "10"}, {PK: "11"}} {
		rows, err := st.QueryEvents(f)
		if err != nil || len(rows) != 1 || rows[0].RowIndex != 1 {
			t.Fatalf("single key: %d %v", len(rows), err)
		}
	}
	for _, key := range []string{
		`{"code":{"type":"integer","value":"10"}}`,
		`{"code":{"type":"integer","value":"10"},"tenant":{"type":"unsigned","value":"9007199254740993"}}`,
		`{"code":{"type":"unsigned","value":"10"},"tenant":{"type":"unsigned","value":"18446744073709551615"}}`,
	} {
		rows, err := st.QueryEvents(store.Filter{Key: key, Table: e.TableName})
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 0 {
			t.Fatalf("partial/wrong key matched: %s", key)
		}
	}
	for _, f := range []store.Filter{{PK: "10", Key: `{}`}, {Key: `{"code":{"type":"null"}}`}, {Key: `{"code":10}`}, {Key: strings.Repeat("x", store.MaxKeyFilterBytes+1)}} {
		if _, err := st.QueryEvents(f); err == nil {
			t.Fatal("invalid key accepted")
		}
	}
}

func TestPagedLegacyIndexAndCorruptKeyDoNotLoadAllImages(t *testing.T) {
	path, db := legacyIndex(t)
	st := openTestStore(t, path)
	first, err := st.QueryPage(context.Background(), store.Filter{}, store.PageRequest{Size: 1})
	if err != nil || first.Events[0].ID != 42 {
		t.Fatalf("legacy page: %+v %v", first, err)
	}
	next, err := st.QueryPage(context.Background(), store.Filter{}, store.PageRequest{Size: 1, Cursor: first.NextCursor})
	if err != nil || next.Events[0].ID != 91 {
		t.Fatalf("legacy next: %+v %v", next, err)
	}
	if _, err := st.QueryEvents(store.Filter{PK: "42"}); err == nil {
		t.Fatal("legacy guessed id used as key metadata")
	}
	if _, err := db.Exec("UPDATE events SET after_json=? WHERE id=42", strings.Repeat("x", store.MaxDetailBytes+1)); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetEvent(context.Background(), 42, ""); err == nil {
		t.Fatal("oversized detail read")
	}
	path = filepath.Join(t.TempDir(), "corrupt.db")
	modern := openTestStore(t, path)
	if err := modern.CommitFile("source", "binlog.000001", []store.Event{snapshotEvent(t)}, false); err != nil {
		t.Fatal(err)
	}
	raw, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	for _, broken := range []string{`invalid JSON`, `{"bad":"text"}`, `["text"]`} {
		if _, err := raw.Exec("UPDATE events SET before_key_json=?,after_key_json=?", broken, broken); err != nil {
			t.Fatal(err)
		}
		page, err := modern.QueryPage(context.Background(), store.Filter{Key: `{"code":{"type":"integer","value":"10"}}`}, store.PageRequest{})
		if err != nil || len(page.Events) != 0 {
			t.Fatalf("corrupt key query failed or matched: %+v %v", page, err)
		}
	}
}

func TestSummaryPageBoundsImagesAndLongKeyLabels(t *testing.T) {
	st := openTestStore(t, filepath.Join(t.TempDir(), "bounded.db"))
	var events []store.Event
	for i := 0; i < 501; i++ {
		e := parsedEvent("binlog.000001", "x", 20, int64(i))
		e.PKValue = strings.Repeat("x", 4096)
		events = append(events, e)
	}
	if err := st.CommitFile("source", "binlog.000001", events, false); err != nil {
		t.Fatal(err)
	}
	page, err := st.QueryPage(context.Background(), store.Filter{}, store.PageRequest{Size: store.MaxPageSize})
	if err != nil || len(page.Events) != store.MaxPageSize || page.NextCursor == "" {
		t.Fatalf("bounded page: %+v %v", page, err)
	}
	for _, e := range page.Events {
		if e.BeforeJSON != "" || e.AfterJSON != "" || e.Snapshot != nil || len(e.PKValue) > 2100 || !strings.Contains(e.PKValue, "truncated") {
			t.Fatal("summary page fetched unbounded content")
		}
	}
}
