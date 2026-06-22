package parser

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
	"binlog-explorer/store"
)

// ── Column cache ─────────────────────────────────────────────────────────────

var (
	colCache   = map[string][]string{}
	colCacheMu sync.Mutex
)

func ResolveSchema(schema string, mapping map[string]string) string {
	if mapped, ok := mapping[schema]; ok {
		return mapped
	}
	return schema
}

func ClearCache() {
    colCacheMu.Lock()
    defer colCacheMu.Unlock()
    colCache = map[string][]string{}
}

func GetCachedColumns(db *sql.DB, dsn, schema, table string, mapping map[string]string) []string {
    schema = ResolveSchema(schema, mapping)
    key := dsn + "|" + schema + "." + table
	colCacheMu.Lock()
	defer colCacheMu.Unlock()
	if cols, ok := colCache[key]; ok {
		return cols
	}
	cols, err := getColumns(db, schema, table)
	if err != nil {
		return nil
	}
	colCache[key] = cols
	return cols
}

func getColumns(db *sql.DB, schema, table string) ([]string, error) {
	rows, err := db.Query(`
		SELECT COLUMN_NAME
		FROM information_schema.columns
		WHERE table_schema = ?
		AND table_name = ?
		ORDER BY ordinal_position
	`, schema, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var cols []string
	for rows.Next() {
		var col string
		if err := rows.Scan(&col); err != nil {
			return nil, err
		}
		cols = append(cols, col)
	}
	return cols, nil
}

// ── Row helpers ───────────────────────────────────────────────────────────────

func rowToMap(cols []string, row []interface{}) map[string]interface{} {
	m := make(map[string]interface{}, len(row))
	for i, v := range row {
		key := fmt.Sprintf("col_%d", i)
		if i < len(cols) {
			key = cols[i]
		}
		if b, ok := v.([]byte); ok {
			m[key] = string(b)
		} else {
			m[key] = v
		}
	}
	return m
}

func marshalRow(cols []string, row []interface{}) string {
	if row == nil {
		return ""
	}
	m := rowToMap(cols, row)
	b, _ := json.Marshal(m)
	return string(b)
}

func extractPK(cols []string, row []interface{}) string {
	if len(row) == 0 {
		return ""
	}
	// Coba cari kolom bernama "id", "ID", atau kolom pertama sebagai fallback
	for i, col := range cols {
		if strings.ToLower(col) == "id" && i < len(row) {
			return fmt.Sprintf("%v", row[i])
		}
	}
	return fmt.Sprintf("%v", row[0])
}

// ── Progress callback ─────────────────────────────────────────────────────────

type ProgressFn func(file string, eventCount int)

// ── ParseFile ────────────────────────────────────────────────────────────────
func ParseFile(
	path string,
	db *sql.DB,
	dsn string, 
	mapping map[string]string,
	onProgress ProgressFn,
) ([]store.Event, error) {
	p := replication.NewBinlogParser()
	var currentSchema string
	var currentTable string
	var events []store.Event

	err := p.ParseFile(path, 0, func(e *replication.BinlogEvent) error {
		switch ev := e.Event.(type) {
		case *replication.TableMapEvent:
			currentSchema = string(ev.Schema)
			currentTable = string(ev.Table)

		case *replication.RowsEvent:
			// Pass mapping ke GetCachedColumns
			cols := GetCachedColumns(db, dsn, currentSchema, currentTable, mapping)
			ts := time.Unix(int64(e.Header.Timestamp), 0)
			file := filepath.Base(path)

			switch e.Header.EventType {
			case replication.WRITE_ROWS_EVENTv2:
				for _, row := range ev.Rows {
					events = append(events, store.Event{
						File:       file,
						Pos:        e.Header.LogPos,
						Timestamp:  ts,
						Action:     "INSERT",
						SchemaName: currentSchema,
						TableName:  currentTable,
						AfterJSON:  marshalRow(cols, row),
						PKValue:    extractPK(cols, row),
					})
				}
			case replication.UPDATE_ROWS_EVENTv2:
				for i := 0; i+1 < len(ev.Rows); i += 2 {
					events = append(events, store.Event{
						File:       file,
						Pos:        e.Header.LogPos,
						Timestamp:  ts,
						Action:     "UPDATE",
						SchemaName: currentSchema,
						TableName:  currentTable,
						BeforeJSON: marshalRow(cols, ev.Rows[i]),
						AfterJSON:  marshalRow(cols, ev.Rows[i+1]),
						PKValue:    extractPK(cols, ev.Rows[i]),
					})
				}
			case replication.DELETE_ROWS_EVENTv2:
				for _, row := range ev.Rows {
					events = append(events, store.Event{
						File:       file,
						Pos:        e.Header.LogPos,
						Timestamp:  ts,
						Action:     "DELETE",
						SchemaName: currentSchema,
						TableName:  currentTable,
						BeforeJSON: marshalRow(cols, row),
						PKValue:    extractPK(cols, row),
					})
				}
			}

			if onProgress != nil {
				onProgress(file, len(events))
			}
		}
		return nil
	})

	return events, err
}