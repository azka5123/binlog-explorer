package parser_test

import (
	"binlog-explorer/parser"
	"database/sql"
	"encoding/binary"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlog-explorer/rowdata"
	"github.com/go-mysql-org/go-mysql/replication"
)

func appendBinlogEvent(data []byte, kind replication.EventType, body []byte) []byte {
	header := make([]byte, replication.EventHeaderSize)
	binary.LittleEndian.PutUint32(header, 1794186000)
	header[4] = byte(kind)
	binary.LittleEndian.PutUint32(header[5:], 123)
	binary.LittleEndian.PutUint32(header[9:], uint32(len(header)+len(body)))
	// Intentionally use LogPos zero: physical offsets must come from the reader.
	return append(append(data, header...), body...)
}

func formatBody() []byte {
	body := make([]byte, 57+40+5)
	binary.LittleEndian.PutUint16(body, 4)
	copy(body[2:52], "8.0.36-test")
	body[56] = replication.EventHeaderSize
	body[57+int(replication.TABLE_MAP_EVENT)-1] = 8
	body[57+int(replication.WRITE_ROWS_EVENTv2)-1] = 10
	body[57+int(replication.UPDATE_ROWS_EVENTv2)-1] = 10
	return body // Checksum algorithm OFF, followed by four unused bytes.
}

func tableBody(id byte, name string) []byte {
	body := []byte{id, 0, 0, 0, 0, 0, 0, 0, 1, 's', 0, byte(len(name))}
	body = append(body, []byte(name)...)
	return append(body, 0, 1, 3, 0, 0) // terminator, one LONG column, no meta, not null.
}

func rowBody(id byte, update bool, values ...uint32) []byte {
	body := []byte{id, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1, 1}
	if update {
		body = append(body, 1)
	}
	for _, value := range values {
		body = append(body, 0)
		body = binary.LittleEndian.AppendUint32(body, value)
	}
	return body
}

func fixtureBinlog() ([]byte, int64, int64) {
	data := append([]byte(nil), replication.BinLogFileHeader...)
	data = appendBinlogEvent(data, replication.FORMAT_DESCRIPTION_EVENT, formatBody())
	data = appendBinlogEvent(data, replication.TABLE_MAP_EVENT, tableBody(1, "first"))
	data = appendBinlogEvent(data, replication.TABLE_MAP_EVENT, tableBody(2, "second"))
	writePos := int64(len(data))
	data = appendBinlogEvent(data, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, 10, 20))
	updatePos := int64(len(data))
	data = appendBinlogEvent(data, replication.UPDATE_ROWS_EVENTv2, rowBody(1, true, 10, 11, 20, 21))
	return data, writePos, updatePos
}

func columnDB(t *testing.T) *sql.DB {
	t.Helper()
	parser.ClearCache()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { db.Close(); parser.ClearCache() })
	if _, err := db.Exec(`ATTACH DATABASE ':memory:' AS information_schema;
	CREATE TABLE information_schema.columns (COLUMN_NAME TEXT, table_schema TEXT, table_name TEXT, ordinal_position INTEGER, DATA_TYPE TEXT, COLUMN_TYPE TEXT, CHARACTER_SET_NAME TEXT, COLLATION_NAME TEXT, IS_NULLABLE TEXT, EXTRA TEXT);
 CREATE TABLE information_schema.key_column_usage (TABLE_SCHEMA TEXT, TABLE_NAME TEXT, COLUMN_NAME TEXT, CONSTRAINT_NAME TEXT, ORDINAL_POSITION INTEGER);
 INSERT INTO information_schema.key_column_usage VALUES ('s', 'first', 'id', 'PRIMARY', 1), ('s', 'second', 'other_id', 'PRIMARY', 1);
	INSERT INTO information_schema.columns VALUES ('id', 's', 'first', 1, 'int', 'int', NULL, NULL, 'NO', ''), ('other_id', 's', 'second', 1, 'int', 'int', NULL, NULL, 'NO', '')`); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestParseFileTracksPhysicalOffsetsRowPairsAndMatchingTableMap(t *testing.T) {
	db := columnDB(t)
	data, writePos, updatePos := fixtureBinlog()
	path := filepath.Join(t.TempDir(), "mysql-bin.000001")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	events, err := parser.ParseFile(path, db, "fixture", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 4 {
		t.Fatalf("got %d changes, expected two inserts and two UPDATE pairs", len(events))
	}
	for i, e := range events {
		wantPos := writePos
		if i >= 2 {
			wantPos = updatePos
		}
		if e.EventStartPos != wantPos || e.RowIndex != int64(i%2) || e.Pos != 0 {
			t.Fatalf("wrong physical order for event %d: %+v", i, e)
		}
		if e.SchemaName != "s" || e.TableName != "first" {
			t.Fatalf("used last table map instead of matching TableID: %+v", e)
		}
		if e.MetadataStatus != "ordered" || e.RowEncodingVersion != rowdata.CurrentVersion {
			t.Fatalf("missing metadata: %+v", e)
		}
	}
	before2, _ := rowdata.Decode(events[2].BeforeJSON, events[2].RowEncodingVersion)
	after2, _ := rowdata.Decode(events[2].AfterJSON, events[2].RowEncodingVersion)
	before3, _ := rowdata.Decode(events[3].BeforeJSON, events[3].RowEncodingVersion)
	after3, _ := rowdata.Decode(events[3].AfterJSON, events[3].RowEncodingVersion)
	if before2["id"].Value != "10" || after2["id"].Value != "11" || before3["id"].Value != "20" || after3["id"].Value != "21" {
		t.Fatalf("UPDATE pairs split incorrectly: %+v", events[2:])
	}
}

func TestParseFileRejectsTruncatedEventsAndMissingMaps(t *testing.T) {
	db := columnDB(t)
	data, _, _ := fixtureBinlog()
	missingMap := appendBinlogEvent(appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, formatBody()), replication.WRITE_ROWS_EVENTv2, rowBody(9, false, 10))
	for name, invalid := range map[string][]byte{
		"partial-header": append(append([]byte(nil), data...), 1, 2, 3),
		"partial-body":   data[:len(data)-2],
		"missing-map":    missingMap,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "mysql-bin.000001")
			if err := os.WriteFile(path, invalid, 0600); err != nil {
				t.Fatal(err)
			}
			events, err := parser.ParseFile(path, db, "fixture", nil, nil)
			if err == nil || len(events) != 0 {
				t.Fatalf("invalid binlog silently accepted: events=%d err=%v", len(events), err)
			}
		})
	}
}

func TestRowsRejectIncompleteUpdatePair(t *testing.T) {
	db := columnDB(t)
	data := appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, formatBody())
	data = appendBinlogEvent(data, replication.TABLE_MAP_EVENT, tableBody(1, "first"))
	data = appendBinlogEvent(data, replication.UPDATE_ROWS_EVENTv2, rowBody(1, true, 1, 2, 3))
	path := filepath.Join(t.TempDir(), "mysql-bin.000001")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	if events, err := parser.ParseFile(path, db, "incomplete-pair", nil, nil); err == nil || len(events) != 0 {
		t.Fatalf("incomplete UPDATE accepted: events=%d err=%v", len(events), err)
	}
}

func TestMissingMappedMetadataReportsSchemaAndCanRetryCorrectMapping(t *testing.T) {
	db := columnDB(t)
	data, _, _ := fixtureBinlog()
	path := filepath.Join(t.TempDir(), "mysql-bin.000001")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	_, err := parser.ParseFile(path, db, "mapping-check", map[string]string{"s": "wrong_schema"}, nil)
	if err == nil || !strings.Contains(err.Error(), "no visible column metadata for wrong_schema.first") || !strings.Contains(err.Error(), "schema_mapping") {
		t.Fatalf("missing metadata cause hidden: %v", err)
	}
	// Failed lookups must not be cached under the corrected mapped schema.
	events, err := parser.ParseFile(path, db, "mapping-check", map[string]string{"s": "s"}, nil)
	if err != nil || len(events) != 4 {
		t.Fatalf("corrected mapping did not recover parsing: %d %v", len(events), err)
	}
}
