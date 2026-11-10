package rowdata_test

import (
	"binlog-explorer/rowdata"
	"reflect"
	"testing"
)

func TestTypedRoundTripPreservesExactValues(t *testing.T) {
	row := rowdata.Row{
		"unsigned": {Type: "unsigned", Value: "18446744073709551615"},
		"signed":   {Type: "integer", Value: "-9223372036854775808"},
		"decimal":  {Type: "decimal", Value: "12345678901234567890.123456789012345678901234567890"},
		"null":     {Type: "null"}, "binary": rowdata.Binary([]byte{0xff, 0, 0x80, '\\', '\''}),
		"text":   rowdata.Text("Halo 世界 🙂 ' \\ \x00\n", "utf8mb4"),
		"latin1": rowdata.Text(string([]byte{0xe9}), "latin1"),
		"json":   {Type: "json", Value: `{"n":18446744073709551615,"nil":null}`},
	}
	raw, err := rowdata.Encode(row)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := rowdata.Decode(raw, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(row, decoded) {
		t.Fatalf("row changed after encode/decode: %+v", decoded)
	}
}

func TestLegacyDecodeDoesNotRoundNumbersOrGuessUnicodeAsBinary(t *testing.T) {
	row, err := rowdata.Decode(`{"n":18446744073709551615,"d":1234567890.12345678901234567890,"text":"é世界","null":null}`, 1)
	if err != nil {
		t.Fatal(err)
	}
	if row["n"].Value != "18446744073709551615" || row["d"].Value != "1234567890.12345678901234567890" || row["text"].Type != "text" || row["null"].Type != "null" {
		t.Fatalf("legacy values changed: %+v", row)
	}
}

func TestDecodeRejectsAmbiguousOrInvalidImages(t *testing.T) {
	for _, tc := range []struct {
		raw     string
		version int
	}{
		{"{}", 1}, {"null", 1}, {"[]", 1}, {`{"a":1,"a":2}`, 1}, {`{"a":1} {"b":2}`, 1},
		{`{"a":{"type":"integer","value":"1","value":"2"}}`, 2},
		{`{"a":{"type":"unsigned","value":"-1"}}`, 2},
		{`{"a":{"type":"integer","value":"9223372036854775808"}}`, 2},
		{`{"a":{"type":"decimal","value":"1); DROP TABLE t"}}`, 2},
		{`{"a":{"type":"float","value":"NaN"}}`, 2},
		{`{"a":{"type":"binary","value":"!"}}`, 2},
		{`{"a":{"type":"text","value":"x","charset":"utf8mb4);DROP"}}`, 2},
		{`{"a":{"type":"null","value":"not-null"}}`, 2},
		{`{"a":{"type":"text","value":null,"charset":"utf8mb4"}}`, 2},
		{`{"a":{"type":"text","value":"x","charset":"utf8mb4","other":"y"}}`, 2},
		{`{"a":1}`, 3}, {string([]byte{'{', '"', 'a', '"', ':', '"', 0xff, '"', '}'}), 1},
	} {
		if _, err := rowdata.Decode(tc.raw, tc.version); err == nil {
			t.Fatalf("invalid image accepted: version=%d %s", tc.version, tc.raw)
		}
	}
}

func TestDiffPreservesNumericPrecisionMissingColumnsAndTypes(t *testing.T) {
	before := rowdata.Row{"n": {Type: "unsigned", Value: "9007199254740992"}, "same": {Type: "integer", Value: "1"}, "removed": {Type: "null"}}
	after := rowdata.Row{"n": {Type: "unsigned", Value: "9007199254740993"}, "same": {Type: "unsigned", Value: "1"}, "added": {Type: "null"}}
	changes := rowdata.Diff(before, after)
	if len(changes) != 4 || changes[0].Column != "added" || changes[1].Before != "9007199254740992" || changes[1].After != "9007199254740993" || changes[3].Before != "1 (integer)" || changes[3].After != "1 (unsigned)" {
		t.Fatalf("diff lost a change: %+v", changes)
	}
}
