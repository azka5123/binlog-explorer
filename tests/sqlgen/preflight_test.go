package sqlgen_test

import (
	"database/sql"
	"strings"
	"testing"

	"binlog-explorer/metadata"
	"binlog-explorer/rowdata"
	"binlog-explorer/sqlgen"
	"binlog-explorer/store"
)

func TestTargetPreflightChecksBothImagesAndPreservesConflictPredicate(t *testing.T) {
	cols := []metadata.Column{
		{Name: "code", DataType: "int", ColumnType: "int", PKOrdinal: 1},
		{Name: "note", DataType: "varchar", ColumnType: "varchar(20)", Charset: "utf8mb4", Nullable: true},
	}
	before, _ := rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "10"}, "note": rowdata.Text("old", "utf8mb4")})
	after, _ := rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "11"}, "note": rowdata.Text("new", "utf8mb4")})
	e := store.Event{ID: 1, SchemaName: "s", TableName: "t", Action: "UPDATE", BeforeJSON: before, AfterJSON: after, RowEncodingVersion: 2}
	if err := sqlgen.CheckTarget(e, cols); err != nil {
		t.Fatal(err)
	}
	stmt, err := sqlgen.Recover(e, nil)
	if err != nil || !strings.Contains(stmt, "WHERE `code` = 10 AND `note` =") {
		t.Fatalf("before-value conflict checks lost: %s %v", stmt, err)
	}
	for _, change := range []func([]metadata.Column){
		func(c []metadata.Column) { c[1].Generated = true },
		func(c []metadata.Column) { c[1].Name = "renamed" },
		func(c []metadata.Column) { c[0].ColumnType = "int unsigned" },
		func(c []metadata.Column) { c[1].Charset = "latin1" },
		func(c []metadata.Column) { c[1].DataType = "blob" },
		func(c []metadata.Column) { c[0].PKOrdinal = 2 },
	} {
		changed := append([]metadata.Column(nil), cols...)
		change(changed)
		if err := sqlgen.CheckTarget(e, changed); err == nil {
			t.Fatalf("changed target accepted: %+v", changed)
		}
	}
	badAfter, _ := rowdata.Encode(rowdata.Row{"code": {Type: "null"}, "note": rowdata.Text("new", "utf8mb4")})
	e.AfterJSON = badAfter
	if err := sqlgen.CheckTarget(e, cols); err == nil {
		t.Fatal("NULL key in after image accepted")
	}
	largeAfter, _ := rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "128"}, "note": rowdata.Text("new", "utf8mb4")})
	e.AfterJSON = largeAfter
	narrow := append([]metadata.Column(nil), cols...)
	narrow[0].DataType, narrow[0].ColumnType = "tinyint", "tinyint"
	if err := sqlgen.CheckTarget(e, narrow); err == nil {
		t.Fatal("value outside target integer range accepted")
	}
}

func TestPreflightChecksEntireSelectionWithSchemaMapping(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`ATTACH DATABASE ':memory:' AS information_schema;
CREATE TABLE information_schema.columns (COLUMN_NAME TEXT, DATA_TYPE TEXT, COLUMN_TYPE TEXT, CHARACTER_SET_NAME TEXT, COLLATION_NAME TEXT, IS_NULLABLE TEXT, EXTRA TEXT, TABLE_SCHEMA TEXT, TABLE_NAME TEXT, ORDINAL_POSITION INTEGER);
CREATE TABLE information_schema.key_column_usage (TABLE_SCHEMA TEXT, TABLE_NAME TEXT, COLUMN_NAME TEXT, CONSTRAINT_NAME TEXT, ORDINAL_POSITION INTEGER);
INSERT INTO information_schema.columns VALUES ('code', 'int', 'int', NULL, NULL, 'NO', '', 'target', 't', 1);
INSERT INTO information_schema.key_column_usage VALUES ('target', 't', 'code', 'PRIMARY', 1);`)
	if err != nil {
		t.Fatal(err)
	}
	row, _ := rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "1"}})
	events := []store.Event{
		{ID: 1, SchemaName: "source", TableName: "t", Action: "INSERT", AfterJSON: row, RowEncodingVersion: 2},
		{ID: 2, SchemaName: "source", TableName: "missing", Action: "INSERT", AfterJSON: row, RowEncodingVersion: 2},
	}
	at := func(i int) store.Event { return events[i] }
	mapping := map[string]string{"source": "target"}
	if err := sqlgen.Preflight(db, 1, at, mapping); err != nil {
		t.Fatal(err)
	}
	if err := sqlgen.Preflight(db, 2, at, mapping); err == nil || !strings.Contains(err.Error(), "event 2") || !strings.Contains(err.Error(), "target.missing") {
		t.Fatalf("later incompatible table was not caught: %v", err)
	}
}

func TestSnapshotPreflightComparesFullDefinitionAndCompositeKeyOrder(t *testing.T) {
	cols := []metadata.Column{{Name: "code", DataType: "int", ColumnType: "int", PKOrdinal: 1}, {Name: "part", DataType: "int", ColumnType: "int", PKOrdinal: 2}}
	before, _ := rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "1"}, "part": {Type: "integer", Value: "2"}})
	after, _ := rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "3"}, "part": {Type: "integer", Value: "2"}})
	e := store.Event{SchemaName: "s", TableName: "t", Action: "UPDATE", BeforeJSON: before, AfterJSON: after, RowEncodingVersion: 2, MetadataStatus: "verified", SnapshotOrigin: "provided", TableID: 1, Snapshot: &metadata.Snapshot{Version: 1, Columns: cols, TableMap: metadata.TableMap{Types: []byte{3, 3}, Meta: []uint16{0, 0}, Nullable: []byte{0}}}}
	e.BeforeKeyJSON, _ = metadata.KeyJSON(cols, before, 2)
	e.AfterKeyJSON, _ = metadata.KeyJSON(cols, after, 2)
	if err := sqlgen.CheckTarget(e, cols); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func([]metadata.Column){
		func(c []metadata.Column) { c[0], c[1] = c[1], c[0] },
		func(c []metadata.Column) { c[0].PKOrdinal, c[1].PKOrdinal = 2, 1 },
		func(c []metadata.Column) { c[0].ColumnType = "int(11)" },
		func(c []metadata.Column) { c[0].Collation = "unexpected" },
	} {
		changed := append([]metadata.Column(nil), cols...)
		change(changed)
		if err := sqlgen.CheckTarget(e, changed); err == nil {
			t.Fatal("historical snapshot mismatch accepted")
		}
	}
	sqlText, err := sqlgen.Recover(e, map[string]string{"s": "mapped"})
	if err != nil || !strings.Contains(sqlText, "`mapped`.`t`") || !strings.Contains(sqlText, "WHERE `code` = 1 AND `part` = 2") {
		t.Fatalf("mapping/before predicates changed: %s %v", sqlText, err)
	}
	e.AfterKeyJSON = e.BeforeKeyJSON
	if _, err := sqlgen.Recover(e, nil); err == nil {
		t.Fatal("SQL generated for corrupted key image")
	}
}

func TestBeforeImageDetectsConflictEvenWhenPrimaryKeyMatches(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE t (code INTEGER PRIMARY KEY, note INTEGER); INSERT INTO t VALUES(1,99)`); err != nil {
		t.Fatal(err)
	}
	before, _ := rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "1"}, "note": {Type: "integer", Value: "5"}})
	after, _ := rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: "2"}, "note": {Type: "integer", Value: "6"}})
	e := store.Event{SchemaName: "main", TableName: "t", Action: "UPDATE", BeforeJSON: before, AfterJSON: after, RowEncodingVersion: 2}
	replay, err := sqlgen.Recover(e, nil)
	if err != nil {
		t.Fatal(err)
	}
	// SQLite lacks MySQL's UPDATE LIMIT syntax. Removing only that suffix keeps
	// the generated assignments and full conflict predicate intact; PK is unique.
	replay = strings.TrimSuffix(replay, " LIMIT 1")
	result, err := db.Exec(replay)
	if err != nil {
		t.Fatal(err)
	}
	count, err := result.RowsAffected()
	if err != nil || count != 0 {
		t.Fatal("stale non-key value was overwritten")
	}
	if _, err := db.Exec("UPDATE t SET note=5 WHERE code=1"); err != nil {
		t.Fatal(err)
	}
	result, err = db.Exec(replay)
	if err != nil {
		t.Fatal(err)
	}
	count, err = result.RowsAffected()
	if err != nil || count != 1 {
		t.Fatal("matching before image did not replay")
	}
	undo, err := sqlgen.Restore(e, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(strings.TrimSuffix(undo, " LIMIT 1")); err != nil {
		t.Fatal(err)
	}
	var note int
	if err := db.QueryRow("SELECT note FROM t WHERE code=1").Scan(&note); err != nil || note != 5 {
		t.Fatal("changed primary key did not undo")
	}
}

func TestStrictSQLRejectsIgnoreAndUsesByteExactTextConflictPredicate(t *testing.T) {
	row, _ := rowdata.Encode(rowdata.Row{"code": rowdata.Text("AbC", "utf8mb4")})
	e := store.Event{ID: 1, SchemaName: "s", TableName: "t", Action: "INSERT", AfterJSON: row, RowEncodingVersion: 2}
	text, err := sqlgen.RecoverStrict(e, nil)
	if err != nil || strings.Contains(text, "IGNORE") {
		t.Fatalf("strict INSERT ignores errors: %s %v", text, err)
	}
	e.Action = "DELETE"
	e.BeforeJSON = row
	e.AfterJSON = ""
	text, err = sqlgen.RecoverStrict(e, nil)
	if err != nil || !strings.Contains(text, "CAST(`code` AS BINARY)") {
		t.Fatalf("text conflict predicate uses collation equality: %s %v", text, err)
	}
	cols := []metadata.Column{{Name: "code", DataType: "varchar", ColumnType: "varchar(20)", Charset: "utf8mb4", PKOrdinal: 1}}
	query, present, err := sqlgen.StateProbe(e, cols, nil, false)
	if err != nil || present || strings.Contains(query, "CAST(") {
		t.Fatalf("absence probe does not honor primary-key collation: %s %v", query, err)
	}
	e.Action = "INSERT"
	e.AfterJSON = row
	e.BeforeJSON = ""
	query, present, err = sqlgen.StateProbe(e, cols, nil, false)
	if err != nil || !present || !strings.Contains(query, "CAST(`code` AS BINARY)") {
		t.Fatalf("present-state probe is not byte exact: %s %v", query, err)
	}
}
