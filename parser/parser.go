package parser

import (
	"bytes"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"sync"
	"time"

	"binlog-explorer/metadata"
	"binlog-explorer/rowdata"
	"binlog-explorer/store"
	"github.com/go-mysql-org/go-mysql/replication"
)

// ── Column cache ─────────────────────────────────────────────────────────────

var (
	colCache   = map[string][]Column{}
	colCacheMu sync.Mutex
)

func ResolveSchema(schema string, mapping map[string]string) string {
	if mapped := mapping[schema]; mapped != "" {
		return mapped
	}
	return schema
}

func ClearCache() {
	colCacheMu.Lock()
	defer colCacheMu.Unlock()
	colCache = map[string][]Column{}
}

func GetCachedColumns(db *sql.DB, dsn, schema, table string, mapping map[string]string) []string {
	cols, err := getCachedMetadata(db, dsn, schema, table, mapping)
	if err != nil {
		return nil
	}
	names := make([]string, len(cols))
	for i := range cols {
		names[i] = cols[i].Name
	}
	return names
}

type Column = metadata.Column

func getCachedMetadata(db *sql.DB, dsn, schema, table string, mapping map[string]string) ([]Column, error) {
	schema = ResolveSchema(schema, mapping)
	key := dsn + "|" + schema + "." + table
	colCacheMu.Lock()
	defer colCacheMu.Unlock()
	if cols, ok := colCache[key]; ok {
		return cols, nil
	}
	cols, err := metadata.Load(db, schema, table)
	if err != nil {
		return nil, err
	}
	// Bound the compatibility cache; scan decoding uses per-table-map metadata.
	if len(colCache) >= 256 {
		colCache = map[string][]Column{}
	}
	colCache[key] = cols
	return cols, nil
}

// ── Row helpers ───────────────────────────────────────────────────────────────

// PKValue remains a display label; SQL predicates use the complete row image.
func extractPK(cols []Column, row []interface{}) (string, error) {
	type keyPart struct {
		Column string        `json:"column"`
		Value  rowdata.Value `json:"value"`
	}
	indices := []int{}
	for i, col := range cols {
		if col.PKOrdinal > 0 {
			indices = append(indices, i)
		}
	}
	sort.Slice(indices, func(i, j int) bool { return cols[indices[i]].PKOrdinal < cols[indices[j]].PKOrdinal })
	if len(indices) == 0 {
		return "", nil
	}
	parts := []keyPart{}
	for _, i := range indices {
		if i >= len(row) || row[i] == nil {
			return "", fmt.Errorf("primary key column %q is absent or NULL", cols[i].Name)
		}
		value, err := encodeValue(cols[i], row[i])
		if err != nil {
			return "", err
		}
		parts = append(parts, keyPart{cols[i].Name, value})
	}
	if len(parts) == 1 {
		v := parts[0].Value
		if v.Type == "integer" || v.Type == "unsigned" {
			return v.Value, nil
		}
	}
	data, err := json.Marshal(parts)
	return string(data), err
}

// Each table map gets a fresh live definition. Reused TableIDs replace the old
// context, and bounded entries prevent metadata from accumulating across files.
type resolvedMetadata struct {
	Columns  []Column
	Snapshot *metadata.Snapshot
	Origin   string
}

type historicalSelection struct {
	History      *metadata.History
	Source, File string
	Position     func() int64
}

func newRowParser(db *sql.DB, dsn string, mapping map[string]string, skipValues func() bool, selection *historicalSelection) (*replication.BinlogParser, func(*replication.RowsEvent) (*resolvedMetadata, error)) {
	type context struct {
		table    *replication.TableMapEvent
		resolved *resolvedMetadata
	}
	contexts := map[uint64]context{}
	columns := func(rows *replication.RowsEvent) (*resolvedMetadata, error) {
		if rows.Table == nil {
			return nil, fmt.Errorf("missing table map")
		}
		if selection == nil || selection.History == nil {
			if cached, ok := contexts[rows.TableID]; ok && cached.table == rows.Table {
				return cached.resolved, nil
			}
		}
		var cols []Column
		var snapshot *metadata.Snapshot
		origin := "live"
		if selection != nil && selection.History != nil {
			var err error
			snapshot, err = selection.History.Lookup(selection.Source, string(rows.Table.Schema), string(rows.Table.Table), selection.File, selection.Position())
			if err != nil {
				return nil, err
			}
			if !bytes.Equal(snapshot.TableMap.Types, rows.Table.ColumnType) || !reflect.DeepEqual(snapshot.TableMap.Meta, rows.Table.ColumnMeta) || !bytes.Equal(snapshot.TableMap.Nullable, rows.Table.NullBitmap) {
				return nil, fmt.Errorf("historical snapshot table map differs from binlog")
			}
			for i, col := range snapshot.Columns {
				if col.Nullable != (rows.Table.NullBitmap[i/8]&(1<<(i%8)) != 0) {
					return nil, fmt.Errorf("historical snapshot nullable flags differ from binlog")
				}
			}
			cols, origin = snapshot.Columns, "provided"
		} else {
			var err error
			cols, err = metadata.Load(db, ResolveSchema(string(rows.Table.Schema), mapping), string(rows.Table.Table))
			if err != nil {
				return nil, err
			}
			snapshot = &metadata.Snapshot{Version: 1, Columns: cols, TableMap: metadata.TableMap{Types: append([]byte(nil), rows.Table.ColumnType...), Meta: append([]uint16(nil), rows.Table.ColumnMeta...), Nullable: append([]byte(nil), rows.Table.NullBitmap...)}}
		}
		if err := prepareTableMetadata(rows.Table, cols); err != nil {
			return nil, err
		}
		resolved := &resolvedMetadata{cols, snapshot, origin}
		if len(contexts) >= 256 {
			contexts = map[uint64]context{}
		}
		contexts[rows.TableID] = context{rows.Table, resolved}
		return resolved, nil
	}
	p := replication.NewBinlogParser()
	p.SetVerifyChecksum(true)
	p.SetTimestampStringLocation(time.UTC)
	p.SetRowsEventDecodeFunc(func(rows *replication.RowsEvent, raw []byte) error {
		pos, err := rows.DecodeHeader(raw)
		if err != nil {
			return err
		}
		if skipValues != nil && skipValues() {
			return nil
		}
		if _, err := columns(rows); err != nil {
			return err
		}
		return rows.DecodeData(pos, raw)
	})
	return p, columns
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
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	header := make([]byte, 4)
	if _, err := io.ReadFull(f, header); err != nil {
		return nil, err
	}
	if !bytes.Equal(header, replication.BinLogFileHeader) {
		return nil, fmt.Errorf("invalid binlog magic header")
	}
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	p, columns := newRowParser(db, dsn, mapping, nil, nil)
	var events []store.Event
	for start := int64(4); start < size; {
		if size-start < replication.EventHeaderSize {
			return nil, fmt.Errorf("incomplete event header at offset %d; retry when binlog is complete", start)
		}
		header := make([]byte, replication.EventHeaderSize)
		if _, err := f.ReadAt(header, start); err != nil {
			return nil, err
		}
		eventSize := int64(binary.LittleEndian.Uint32(header[9:13]))
		if eventSize < replication.EventHeaderSize {
			return nil, fmt.Errorf("invalid event size at offset %d", start)
		}
		if eventSize > size-start {
			return nil, fmt.Errorf("incomplete event body at offset %d; retry when binlog is complete", start)
		}
		if start == 4 && replication.EventType(header[4]) != replication.FORMAT_DESCRIPTION_EVENT {
			return nil, fmt.Errorf("missing format description at offset 4")
		}
		if replication.EventType(header[4]) == replication.TRANSACTION_PAYLOAD_EVENT {
			return nil, fmt.Errorf("compressed transaction payload is not supported; scan an uncompressed ROW binlog")
		}
		raw := make([]byte, int(eventSize))
		if _, err := f.ReadAt(raw, start); err != nil {
			return nil, err
		}
		event, err := decodeEvent(p, raw)
		if err != nil {
			return nil, fmt.Errorf("parse %s at offset %d: %w", filepath.Base(path), start, err)
		}
		if rows, ok := event.Event.(*replication.RowsEvent); ok {
			resolved, err := columns(rows)
			if err != nil {
				return nil, err
			}
			parsed, err := rowsToEvents(filepath.Base(path), start, event, resolved)
			if err != nil {
				return nil, err
			}
			events = append(events, parsed...)
			if onProgress != nil {
				onProgress(filepath.Base(path), len(events))
			}
		}
		start += eventSize
	}
	return events, nil
}

func rowsToEvents(file string, start int64, e *replication.BinlogEvent, resolved *resolvedMetadata) ([]store.Event, error) {
	rows := e.Event.(*replication.RowsEvent)
	cols := resolved.Columns
	if rows.Table == nil {
		return nil, fmt.Errorf("missing table map")
	}
	var action string
	stride := 1
	switch e.Header.EventType {
	case replication.WRITE_ROWS_EVENTv0, replication.WRITE_ROWS_EVENTv1, replication.WRITE_ROWS_EVENTv2:
		action = "INSERT"
	case replication.DELETE_ROWS_EVENTv0, replication.DELETE_ROWS_EVENTv1, replication.DELETE_ROWS_EVENTv2:
		action = "DELETE"
	case replication.UPDATE_ROWS_EVENTv0, replication.UPDATE_ROWS_EVENTv1, replication.UPDATE_ROWS_EVENTv2:
		action = "UPDATE"
		stride = 2
	default:
		return nil, fmt.Errorf("unsupported row event type %s", e.Header.EventType)
	}
	if len(rows.Rows)%stride != 0 {
		return nil, fmt.Errorf("UPDATE event has incomplete before/after pair")
	}
	if len(rows.Rows) == 0 || len(cols) == 0 || rows.ColumnCount != uint64(len(cols)) {
		return nil, fmt.Errorf("row/column metadata is empty or mismatched")
	}
	for _, skipped := range rows.SkippedColumns {
		if len(skipped) > 0 {
			return nil, fmt.Errorf("partial row image is unsupported; binlog_row_image=FULL is required")
		}
	}
	var events []store.Event
	for i := 0; i < len(rows.Rows); i += stride {
		key, err := extractPK(cols, rows.Rows[i])
		if err != nil {
			return nil, err
		}
		event := store.Event{File: file, Pos: e.Header.LogPos, Timestamp: time.Unix(int64(e.Header.Timestamp), 0).UTC(),
			SchemaName: string(rows.Table.Schema), TableName: string(rows.Table.Table), Action: action,
			EventStartPos: start, RowIndex: int64(i / stride), RowEncodingVersion: rowdata.CurrentVersion, MetadataStatus: "ordered",
			PKValue: key, TableID: rows.TableID, Snapshot: resolved.Snapshot, SnapshotOrigin: resolved.Origin}
		switch action {
		case "INSERT":
			image, err := encodeRow(cols, rows.Rows[i])
			if err != nil {
				return nil, fmt.Errorf("row %d after image: %w", i, err)
			}
			event.AfterJSON = image
		case "DELETE":
			image, err := encodeRow(cols, rows.Rows[i])
			if err != nil {
				return nil, fmt.Errorf("row %d before image: %w", i, err)
			}
			event.BeforeJSON = image
		case "UPDATE":
			before, err := encodeRow(cols, rows.Rows[i])
			if err != nil {
				return nil, fmt.Errorf("row %d before image: %w", i/2, err)
			}
			after, err := encodeRow(cols, rows.Rows[i+1])
			if err != nil {
				return nil, fmt.Errorf("row %d after image: %w", i/2, err)
			}
			event.BeforeJSON, event.AfterJSON = before, after
		}
		if resolved.Origin == "provided" {
			event.MetadataStatus = "verified"
		}
		event.BeforeKeyJSON, err = metadata.KeyJSON(cols, event.BeforeJSON, event.RowEncodingVersion)
		if err != nil {
			return nil, err
		}
		event.AfterKeyJSON, err = metadata.KeyJSON(cols, event.AfterJSON, event.RowEncodingVersion)
		if err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	return events, nil
}
