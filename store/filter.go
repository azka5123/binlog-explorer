package store

import (
	"fmt"
	"strings"
	"time"

	"binlog-explorer/rowdata"
)

const MaxKeyFilterBytes = 16 * 1024

// filterSQL is shared by detail/range queries and the paged summary reader.
func filterSQL(f Filter, version int) (string, []any, error) {
	if f.PK != "" && f.Key != "" {
		return "", nil, fmt.Errorf("choose either --pk or --key")
	}
	if len(f.PK) > MaxKeyFilterBytes || len(f.Key) > MaxKeyFilterBytes {
		return "", nil, fmt.Errorf("key filter exceeds 16 KiB")
	}
	if !f.From.IsZero() && !f.To.IsZero() && f.From.After(f.To) {
		return "", nil, fmt.Errorf("From must not be after To")
	}
	if f.SourceID != "" && version < 1 {
		return "", nil, fmt.Errorf("source filter requires index v1 or newer")
	}
	clause := ""
	args := []any{}
	for _, item := range []struct{ column, value string }{{"e.schema_name", f.Schema}, {"e.table_name", f.Table}, {"e.action", f.Action}, {"b.source_id", f.SourceID}} {
		if item.value != "" {
			clause += " AND " + item.column + " = ?"
			args = append(args, item.value)
		}
	}
	if f.EventID > 0 {
		clause += " AND e.id = ?"
		args = append(args, f.EventID)
	}
	if !f.From.IsZero() {
		clause += " AND unixepoch(e.timestamp)>=unixepoch(?)"
		args = append(args, f.From.Format(time.RFC3339))
	}
	if !f.To.IsZero() {
		clause += " AND unixepoch(e.timestamp)<=unixepoch(?)"
		args = append(args, f.To.Format(time.RFC3339))
	}
	if f.PK == "" && f.Key == "" {
		return clause, args, nil
	}
	if version < 2 {
		return "", nil, fmt.Errorf("key filter requires recorded snapshot/typed key metadata (index v2 or newer); rescan legacy rows")
	}
	var key rowdata.Row
	if f.Key != "" {
		var err error
		key, err = rowdata.Decode(f.Key, rowdata.CurrentVersion)
		if err != nil {
			return "", nil, fmt.Errorf("--key requires a complete typed key JSON object")
		}
		for _, v := range key {
			if v.Type == "null" {
				return "", nil, fmt.Errorf("primary key cannot be NULL")
			}
		}
	}
	predicates := []string{}
	for _, column := range []string{"e.before_key_json", "e.after_key_json"} {
		// A corrupt JSON blob cannot break the whole result query. Detail loading
		// validates the original snapshot and keys before showing/executing rows.
		safe := "CASE WHEN json_valid(" + column + ") THEN CASE WHEN json_type(" + column + ")='array' THEN " + column + " ELSE '[]' END ELSE '[]' END"
		part := "json_type(" + safe + ")='array' AND json_array_length(" + safe + ")=?"
		if f.PK != "" {
			args = append(args, 1, f.PK)
			part += " AND json_extract(" + safe + ",'$[0].value.value')=?"
		} else {
			args = append(args, len(key))
			for _, name := range key.Keys() {
				v := key[name]
				part += " AND EXISTS(SELECT 1 FROM json_each(" + safe + ") k WHERE json_extract(CASE WHEN k.type='object' THEN k.value ELSE '{}' END,'$.column')=? AND json_extract(CASE WHEN k.type='object' THEN k.value ELSE '{}' END,'$.value.type')=? AND COALESCE(json_extract(CASE WHEN k.type='object' THEN k.value ELSE '{}' END,'$.value.value'),'')=? AND COALESCE(json_extract(CASE WHEN k.type='object' THEN k.value ELSE '{}' END,'$.value.charset'),'')=?)"
				args = append(args, name, v.Type, v.Value, v.Charset)
			}
		}
		predicates = append(predicates, "("+part+")")
	}
	clause += " AND e.schema_snapshot_id IS NOT NULL AND (" + strings.Join(predicates, " OR ") + ")"
	return clause, args, nil
}
