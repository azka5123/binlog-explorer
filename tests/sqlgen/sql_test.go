package sqlgen_test

import (
	"binlog-explorer/sqlgen"
	"strings"
	"testing"

	"binlog-explorer/rowdata"
	"binlog-explorer/store"
)

func TestLegacyNullPredicatesPrecisionAndDeterministicIdentifiers(t *testing.T) {
	e := store.Event{ID: 42, SchemaName: "s`x", TableName: "t`x", Action: "UPDATE", BeforeJSON: `{"z":null,"a` + "`" + `x":18446744073709551615}`, AfterJSON: `{"a` + "`" + `x":18446744073709551614,"z":null}`, RowEncodingVersion: 1}
	undo, err := sqlgen.Restore(e, map[string]string{"s`x": "mapped`schema"})
	if err != nil {
		t.Fatal(err)
	}
	want := "UPDATE `mapped``schema`.`t``x` SET `a``x` = 18446744073709551615, `z` = NULL WHERE `a``x` = 18446744073709551614 AND `z` IS NULL LIMIT 1"
	if undo != want {
		t.Fatalf("wrong NULL/precision/quoting: %s", undo)
	}
	for i := 0; i < 10; i++ {
		again, err := sqlgen.Restore(e, map[string]string{"s`x": "mapped`schema"})
		if err != nil || again != undo {
			t.Fatal("SQL is not deterministic")
		}
	}
}

func TestTypedSQLPreservesBytesAndIgnoresStringEscapeModes(t *testing.T) {
	row := rowdata.Row{"text": rowdata.Text("é世界 ' \\ \x00\n", "utf8mb4"), "bytes": rowdata.Binary([]byte{0xff, 0, '\\', '\''}), "n": {Type: "unsigned", Value: "18446744073709551615"}, "d": {Type: "decimal", Value: "1.000000000000000000000000000001"}}
	raw, err := rowdata.Encode(row)
	if err != nil {
		t.Fatal(err)
	}
	e := store.Event{SchemaName: "s", TableName: "t", Action: "INSERT", AfterJSON: raw, RowEncodingVersion: 2}
	forward, err := sqlgen.Recover(e, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range []string{"INSERT IGNORE", "X'ff005c27'", "18446744073709551615", "1.000000000000000000000000000001", "USING utf8mb4"} {
		if !strings.Contains(forward, value) {
			t.Fatalf("SQL omitted exact value %q: %s", value, forward)
		}
	}
	if strings.Contains(forward, "\\") {
		t.Fatal("SQL relies on backslash escaping")
	}
	undo, err := sqlgen.Restore(e, nil)
	if err != nil || !strings.Contains(undo, "DELETE FROM") || !strings.Contains(undo, "X'ff005c27'") {
		t.Fatalf("binary undo differs: %s %v", undo, err)
	}
}

func TestLegacyQuotesAndInvalidImages(t *testing.T) {
	e := store.Event{ID: 7, SchemaName: "s", TableName: "t", Action: "INSERT", AfterJSON: `{"v":"it's"}`, RowEncodingVersion: 1}
	query, err := sqlgen.Recover(e, nil)
	if err != nil || !strings.Contains(query, "'it''s'") {
		t.Fatalf("quote escaping failed: %s %v", query, err)
	}
	for _, raw := range []string{"", "{}", "null", `{"a":1,"a":2}`} {
		e.AfterJSON = raw
		if _, err := sqlgen.Recover(e, nil); err == nil || !strings.Contains(err.Error(), "event 7") {
			t.Fatalf("invalid image without event context: %q %v", raw, err)
		}
	}
	e.Action = "UPDATE"
	e.BeforeJSON = `{"a":1}`
	e.AfterJSON = `{"b":1}`
	if _, err := sqlgen.Restore(e, nil); err == nil {
		t.Fatal("mismatched UPDATE columns accepted")
	}
	e.SchemaName = "invalid\x00name"
	if _, err := sqlgen.Restore(e, nil); err == nil {
		t.Fatal("NUL identifier accepted")
	}
}
