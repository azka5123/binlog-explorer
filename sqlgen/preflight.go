package sqlgen

import (
	"database/sql"
	"fmt"
	"strconv"
	"strings"

	"binlog-explorer/metadata"
	"binlog-explorer/rowdata"
	"binlog-explorer/store"
)

// Preflight checks the entire selection before the first DML statement. It
// retains only the current table definition and does not copy the event slice.
// Persisted snapshots also verify the complete decoding definition.
func Preflight(db *sql.DB, count int, eventAt func(int) store.Event, mapping map[string]string) error {
	var previousSchema, previousTable string
	var cols []metadata.Column
	for i := 0; i < count; i++ {
		e := eventAt(i)
		schema := e.SchemaName
		if mapped := mapping[schema]; mapped != "" {
			schema = mapped
		}
		if cols == nil || schema != previousSchema || e.TableName != previousTable {
			var err error
			cols, err = metadata.Load(db, schema, e.TableName)
			if err != nil {
				return fmt.Errorf("preflight event %d: %w", e.ID, err)
			}
			previousSchema, previousTable = schema, e.TableName
		}
		if err := CheckTarget(e, cols); err != nil {
			return fmt.Errorf("preflight event %d (%s.%s): %w", e.ID, schema, e.TableName, err)
		}
	}
	return nil
}

// CheckTarget is shared by all execute paths; no SQL is generated from guessed
// columns. Full before/after predicates remain unchanged to detect conflicts.
func CheckTarget(e store.Event, cols []metadata.Column) error {
	if e.MetadataStatus == "verified" && e.Snapshot == nil {
		return fmt.Errorf("verified event has no decoding snapshot")
	}
	if e.Snapshot != nil {
		if err := e.Snapshot.MatchTarget(cols); err != nil {
			return err
		}
		for _, image := range []struct{ raw, key string }{{e.BeforeJSON, e.BeforeKeyJSON}, {e.AfterJSON, e.AfterKeyJSON}} {
			key, err := metadata.KeyJSON(e.Snapshot.Columns, image.raw, e.RowEncodingVersion)
			if err != nil || key != image.key {
				return fmt.Errorf("recorded key differs from row image")
			}
		}
	}

	if err := metadata.Validate(cols); err != nil {
		return err
	}
	images := []string{}
	switch e.Action {
	case "INSERT":
		images = append(images, e.AfterJSON)
	case "DELETE":
		images = append(images, e.BeforeJSON)
	case "UPDATE":
		images = append(images, e.BeforeJSON, e.AfterJSON)
	default:
		return fmt.Errorf("unknown action %q", e.Action)
	}
	for _, raw := range images {
		row, err := rowdata.Decode(raw, e.RowEncodingVersion)
		if err != nil {
			return err
		}
		if len(row) != len(cols) {
			return fmt.Errorf("target columns differ from recorded row; historical schema is required")
		}
		for _, col := range cols {
			v, ok := row[col.Name]
			if !ok {
				return fmt.Errorf("target column %q is absent from recorded row", col.Name)
			}
			if col.Generated {
				return fmt.Errorf("generated column %q requires separate replay support", col.Name)
			}
			if v.Type == "null" {
				if !col.Nullable || col.PKOrdinal > 0 {
					return fmt.Errorf("column %q cannot accept NULL", col.Name)
				}
				continue
			}
			if !targetValueCompatible(v, col, e.RowEncodingVersion) {
				return fmt.Errorf("column %q: recorded value type/charset differs from target", col.Name)
			}
		}
	}
	return nil
}

func targetValueCompatible(v rowdata.Value, col metadata.Column, version int) bool {
	unsigned := strings.Contains(strings.ToLower(col.ColumnType), "unsigned")
	if unsigned && strings.HasPrefix(v.Value, "-") {
		return false
	}
	switch col.DataType {
	case "tinyint", "smallint", "mediumint", "int", "integer", "bigint":
		bits := map[string]int{"tinyint": 8, "smallint": 16, "mediumint": 24, "int": 32, "integer": 32, "bigint": 64}[col.DataType]
		if unsigned {
			if _, err := strconv.ParseUint(v.Value, 10, bits); err != nil {
				return false
			}
		} else if _, err := strconv.ParseInt(v.Value, 10, bits); err != nil {
			return false
		}
		if version < 2 {
			return v.Type == "number" || v.Type == "bool"
		}
		if unsigned {
			return v.Type == "unsigned"
		}
		return v.Type == "integer"
	case "decimal", "numeric":
		return v.Type == "decimal" || (version < 2 && v.Type == "number")
	case "float", "double":
		return v.Type == "float" || (version < 2 && v.Type == "number")
	case "bit", "set":
		return v.Type == "unsigned" || (version < 2 && v.Type == "number")
	case "enum", "year":
		return v.Type == "integer" || (version < 2 && v.Type == "number")
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		return v.Type == "binary"
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext":
		return (v.Type == "text" || v.Type == "text_bytes") && col.Charset == v.Charset
	case "json":
		return v.Type == "json"
	case "timestamp":
		return v.Type == "timestamp" || v.Type == "temporal"
	case "date", "datetime", "time":
		return v.Type == "temporal"
	}
	return false
}
