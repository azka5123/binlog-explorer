package parser_test

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlog-explorer/parser"
	"binlog-explorer/rowdata"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

func TestPrimaryKeyUsesDeclaredColumnsAndCompositeOrder(t *testing.T) {
	for _, tc := range []struct {
		name                string
		firstKey, secondKey int
		want                string
	}{
		{"non-id-key", 0, 1, "20"},
		{"no-key", 0, 0, ""},
		{"composite", 2, 1, "composite"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cols := []fixtureColumn{
				{column: parser.Column{Name: "id", DataType: "int", ColumnType: "int", PKOrdinal: tc.firstKey}, kind: mysql.MYSQL_TYPE_LONG},
				{column: parser.Column{Name: "code", DataType: "int", ColumnType: "int", PKOrdinal: tc.secondKey}, kind: mysql.MYSQL_TYPE_LONG},
			}
			values := binary.LittleEndian.AppendUint32(nil, 10)
			values = binary.LittleEndian.AppendUint32(values, 20)
			events, err := parseValues(t, cols, 3, values)
			if err != nil || len(events) != 1 {
				t.Fatalf("parse: %v %v", events, err)
			}
			if tc.want != "composite" {
				if events[0].PKValue != tc.want {
					t.Fatalf("guessed wrong primary key: %s", events[0].PKValue)
				}
				return
			}
			var key []struct {
				Column string
				Value  rowdata.Value
			}
			if err := json.Unmarshal([]byte(events[0].PKValue), &key); err != nil {
				t.Fatal(err)
			}
			if len(key) != 2 || key[0].Column != "code" || key[0].Value.Value != "20" || key[1].Column != "id" || key[1].Value.Value != "10" {
				t.Fatalf("composite order/values lost: %+v", key)
			}
		})
	}
}

func TestMetadataRefreshesWhenTableIDIsReused(t *testing.T) {
	db := columnDB(t)
	data := appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, formatBody())
	for _, value := range []uint32{10, 20} {
		data = appendBinlogEvent(data, replication.TABLE_MAP_EVENT, tableBody(1, "first"))
		data = appendBinlogEvent(data, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, value))
	}
	path := filepath.Join(t.TempDir(), "mysql-bin.000001")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	var updateErr error
	events, err := parser.ParseFile(path, db, "refresh", nil, func(_ string, count int) {
		if count == 1 {
			_, updateErr = db.Exec("UPDATE information_schema.columns SET DATA_TYPE='bigint', COLUMN_TYPE='bigint' WHERE table_name='first'")
		}
	})
	if updateErr != nil {
		t.Fatal(updateErr)
	}
	if err == nil || !strings.Contains(err.Error(), "binlog type differs") || len(events) != 0 {
		t.Fatalf("stale cached schema accepted reused table map: %+v %v", events, err)
	}
}

func TestFullBinlogMetadataRejectsKeyAndSignednessMismatch(t *testing.T) {
	for _, optional := range [][]byte{
		{1, 1, 0x80}, // SIGNEDNESS: unsigned LONG, but live metadata is signed.
		{8, 1, 0},    // SIMPLE_PRIMARY_KEY: column 0, but live table has no PK.
	} {
		db := columnDB(t)
		if _, err := db.Exec("DELETE FROM information_schema.key_column_usage"); err != nil {
			t.Fatal(err)
		}
		data := appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, formatBody())
		data = appendBinlogEvent(data, replication.TABLE_MAP_EVENT, append(tableBody(1, "first"), optional...))
		data = appendBinlogEvent(data, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, 10))
		path := filepath.Join(t.TempDir(), "mysql-bin.000001")
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		if events, err := parser.ParseFile(path, db, path, nil, nil); err == nil || len(events) != 0 {
			t.Fatalf("conflicting FULL metadata accepted: %+v %v", events, err)
		}
	}
}

func TestBinlogDecimalPrecisionMustMatchLiveMetadata(t *testing.T) {
	cols := []fixtureColumn{{column: parser.Column{Name: "amount", DataType: "decimal", ColumnType: "decimal(10,2)"}, kind: mysql.MYSQL_TYPE_NEWDECIMAL, meta: []byte{12, 2}}}
	if events, err := parseValues(t, cols, 1, []byte{0}); err == nil || len(events) != 0 || !strings.Contains(err.Error(), "precision/parameters differ") {
		t.Fatalf("mismatched decimal precision accepted: %+v %v", events, err)
	}
}
