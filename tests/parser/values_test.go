package parser_test

import (
	"encoding/binary"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"binlog-explorer/parser"
	"binlog-explorer/rowdata"
	"binlog-explorer/store"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

func TestUnsignedBigintDecodedExactlyBeforeSerialization(t *testing.T) {
	db := columnDB(t)
	if _, err := db.Exec("UPDATE information_schema.columns SET DATA_TYPE='bigint', COLUMN_TYPE='bigint unsigned' WHERE table_name='first'"); err != nil {
		t.Fatal(err)
	}
	data := appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, formatBody())
	table := tableBody(1, "first")
	table[len(table)-3] = 8
	data = appendBinlogEvent(data, replication.TABLE_MAP_EVENT, table)
	body := []byte{1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1, 1, 0}
	body = binary.LittleEndian.AppendUint64(body, math.MaxUint64)
	data = appendBinlogEvent(data, replication.WRITE_ROWS_EVENTv2, body)
	path := filepath.Join(t.TempDir(), "binlog.000001")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	events, err := parser.ParseFile(path, db, "unsigned", nil, nil)
	if err != nil || len(events) != 1 {
		t.Fatalf("parse: %+v %v", events, err)
	}
	row, err := rowdata.Decode(events[0].AfterJSON, 2)
	if err != nil || row["id"].Type != "unsigned" || row["id"].Value != "18446744073709551615" {
		t.Fatalf("unsigned bigint was reinterpreted/rounded: %+v %v", row, err)
	}
}

type fixtureColumn struct {
	column parser.Column
	kind   byte
	meta   []byte
}

// Exercise value validation through the public parser with actual encoded rows.
func parseValues(t *testing.T, cols []fixtureColumn, bitmap byte, values []byte) ([]store.Event, error) {
	t.Helper()
	db := columnDB(t)
	if _, err := db.Exec("DELETE FROM information_schema.columns"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("DELETE FROM information_schema.key_column_usage"); err != nil {
		t.Fatal(err)
	}
	types, meta := []byte{}, []byte{}
	for i, col := range cols {
		nullable := "YES"
		if col.column.PKOrdinal > 0 {
			nullable = "NO"
			if _, err := db.Exec("INSERT INTO information_schema.key_column_usage VALUES ('s', 'first', ?, 'PRIMARY', ?)", col.column.Name, col.column.PKOrdinal); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := db.Exec("INSERT INTO information_schema.columns VALUES (?, 's', 'first', ?, ?, ?, ?, '', ?, '')", col.column.Name, i+1, col.column.DataType, col.column.ColumnType, col.column.Charset, nullable); err != nil {
			t.Fatal(err)
		}
		types = append(types, col.kind)
		meta = append(meta, col.meta...)
	}
	data := appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, formatBody())
	table := []byte{1, 0, 0, 0, 0, 0, 0, 0, 1, 's', 0, 5, 'f', 'i', 'r', 's', 't', 0, byte(len(cols))}
	table = append(table, types...)
	table = append(table, byte(len(meta)))
	table = append(table, meta...)
	table = append(table, 0) // One nullable bitmap byte for these small fixtures.
	data = appendBinlogEvent(data, replication.TABLE_MAP_EVENT, table)
	body := []byte{1, 0, 0, 0, 0, 0, 0, 0, 2, 0, byte(len(cols)), bitmap, 0}
	body = append(body, values...)
	data = appendBinlogEvent(data, replication.WRITE_ROWS_EVENTv2, body)
	path := filepath.Join(t.TempDir(), "binlog.000001")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	return parser.ParseFile(path, db, path, nil, nil)
}

// MySQL packs positive decimal digits into big-endian groups of up to nine.
func packedDecimal(value string) []byte {
	parts := strings.Split(value, ".")
	widths := []int{0, 1, 1, 2, 2, 3, 3, 4, 4, 4}
	result := []byte{}
	appendGroup := func(digits string) {
		n, err := strconv.ParseUint(digits, 10, 32)
		if err != nil {
			panic(err)
		}
		width := widths[len(digits)]
		for shift := (width - 1) * 8; shift >= 0; shift -= 8 {
			result = append(result, byte(n>>shift))
		}
	}
	integer := parts[0]
	if rem := len(integer) % 9; rem > 0 {
		appendGroup(integer[:rem])
		integer = integer[rem:]
	}
	for len(integer) > 0 {
		appendGroup(integer[:9])
		integer = integer[9:]
	}
	fraction := parts[1]
	for len(fraction) >= 9 {
		appendGroup(fraction[:9])
		fraction = fraction[9:]
	}
	if len(fraction) > 0 {
		appendGroup(fraction)
	}
	result[0] ^= 0x80
	return result
}

func TestRowEncodingRejectsPartialAndKeepsDecimalFloatAndBinaryTypes(t *testing.T) {
	decimal := "12345678901234567890.123456789012345678901234567890"
	cols := []fixtureColumn{
		{parser.Column{Name: "decimal", DataType: "decimal", ColumnType: "decimal(50,30)"}, mysql.MYSQL_TYPE_NEWDECIMAL, []byte{50, 30}},
		{parser.Column{Name: "binary", DataType: "blob", ColumnType: "blob"}, mysql.MYSQL_TYPE_BLOB, []byte{4}},
		{parser.Column{Name: "float", DataType: "float", ColumnType: "float"}, mysql.MYSQL_TYPE_FLOAT, []byte{4}},
		{parser.Column{Name: "text", DataType: "varchar", ColumnType: "varchar(100)", Charset: "utf8mb4"}, mysql.MYSQL_TYPE_VARCHAR, []byte{144, 1}},
	}
	values := packedDecimal(decimal)
	values = binary.LittleEndian.AppendUint32(values, 2)
	values = append(values, 0xff, 0)
	values = binary.LittleEndian.AppendUint32(values, math.Float32bits(0.1))
	utf8Text := []byte("é🙂")
	prefix := append([]byte(nil), values...)
	values = binary.LittleEndian.AppendUint16(values, uint16(len(utf8Text)))
	values = append(values, utf8Text...)
	events, err := parseValues(t, cols, 0x0f, values)
	if err != nil || len(events) != 1 {
		t.Fatalf("parse: events=%d err=%v", len(events), err)
	}
	row, err := rowdata.Decode(events[0].AfterJSON, 2)
	if err != nil {
		t.Fatal(err)
	}
	if row["decimal"].Value != decimal || row["binary"].Type != "binary" || row["text"].Type != "text" || row["float"].Value != "0.10000000149011612" {
		t.Fatalf("values lost type/precision: %+v", row)
	}
	if events, err := parseValues(t, cols, 0x07, prefix); err == nil || len(events) != 0 {
		t.Fatal("missing column treated as NULL")
	}
	if events, err := parseValues(t, cols, 0x0f, values[:1]); err == nil || len(events) != 0 {
		t.Fatal("truncated row accepted")
	}
	doubleCols := []fixtureColumn{{parser.Column{Name: "n", DataType: "double", ColumnType: "double"}, mysql.MYSQL_TYPE_DOUBLE, []byte{8}}}
	if events, err := parseValues(t, doubleCols, 1, binary.LittleEndian.AppendUint64(nil, math.Float64bits(math.Inf(1)))); err == nil || len(events) != 0 {
		t.Fatal("infinite float accepted")
	}
	textCols := cols[3:]
	if events, err := parseValues(t, textCols, 1, []byte{1, 0, 0xff}); err == nil || len(events) != 0 {
		t.Fatal("invalid UTF-8 silently replaced")
	}
}
