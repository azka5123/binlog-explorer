// Package sqlgen builds the same deterministic SQL for CLI and TUI.
package sqlgen

import (
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strings"
	"unicode/utf8"

	"binlog-explorer/rowdata"
	"binlog-explorer/store"
)

func Restore(e store.Event, mapping map[string]string) (string, error) {
	return generate(e, mapping, true, false)
}
func Recover(e store.Event, mapping map[string]string) (string, error) {
	return generate(e, mapping, false, false)
}

// Strict variants are used by the transactional executor. Existing preview
// APIs retain their compatibility behavior until transaction planning is wired.
func RestoreStrict(e store.Event, mapping map[string]string) (string, error) {
	return generate(e, mapping, true, true)
}
func RecoverStrict(e store.Event, mapping map[string]string) (string, error) {
	return generate(e, mapping, false, true)
}

func Identifier(name string) (string, error) {
	if name == "" || strings.ContainsRune(name, 0) || !utf8.ValidString(name) {
		return "", fmt.Errorf("invalid empty/NUL identifier")
	}
	return "`" + strings.ReplaceAll(name, "`", "``") + "`", nil
}

func generate(e store.Event, mapping map[string]string, reverse, strict bool) (string, error) {
	fail := func(err error) (string, error) { return "", fmt.Errorf("event %d: %w", e.ID, err) }
	if e.Snapshot != nil {
		if err := CheckTarget(e, e.Snapshot.Columns); err != nil {
			return fail(err)
		}
	}
	if e.MetadataStatus == "verified" && e.Snapshot == nil {
		return fail(fmt.Errorf("verified event has no snapshot"))
	}
	schema := e.SchemaName
	if mapped := mapping[schema]; mapped != "" {
		schema = mapped
	}
	s, err := Identifier(schema)
	if err != nil {
		return fail(err)
	}
	t, err := Identifier(e.TableName)
	if err != nil {
		return fail(err)
	}
	table := s + "." + t
	var before, after rowdata.Row
	if e.Action == "DELETE" || e.Action == "UPDATE" {
		before, err = rowdata.Decode(e.BeforeJSON, e.RowEncodingVersion)
		if err != nil {
			return fail(fmt.Errorf("before image: %w", err))
		}
	}
	if e.Action == "INSERT" || e.Action == "UPDATE" {
		after, err = rowdata.Decode(e.AfterJSON, e.RowEncodingVersion)
		if err != nil {
			return fail(fmt.Errorf("after image: %w", err))
		}
	}
	if e.Action == "UPDATE" && !rowdata.SameColumns(before, after) {
		return fail(fmt.Errorf("UPDATE before/after columns differ; a complete row image is required"))
	}
	action := e.Action
	if reverse {
		switch action {
		case "INSERT":
			action = "DELETE"
			before = after
		case "DELETE":
			action = "INSERT"
			after = before
		case "UPDATE":
			before, after = after, before
		}
	}
	var result string
	switch action {
	case "INSERT":
		cols, vals := []string{}, []string{}
		for _, key := range after.Keys() {
			col, err := Identifier(key)
			if err != nil {
				return fail(err)
			}
			value, err := literal(after[key], e.RowEncodingVersion)
			if err != nil {
				return fail(err)
			}
			cols = append(cols, col)
			vals = append(vals, value)
		}
		verb := "INSERT INTO"
		if !reverse && !strict {
			verb = "INSERT IGNORE INTO"
		}
		result = fmt.Sprintf("%s %s (%s) VALUES (%s)", verb, table, strings.Join(cols, ", "), strings.Join(vals, ", "))
	case "DELETE", "UPDATE":
		wheres := []string{}
		for _, key := range before.Keys() {
			col, err := Identifier(key)
			if err != nil {
				return fail(err)
			}
			if before[key].Type == "null" {
				wheres = append(wheres, col+" IS NULL")
				continue
			}
			value, err := literal(before[key], e.RowEncodingVersion)
			if err != nil {
				return fail(err)
			}
			if strict && (before[key].Type == "text" || before[key].Type == "text_bytes") {
				wheres = append(wheres, "CAST("+col+" AS BINARY) = CAST("+value+" AS BINARY)")
			} else {
				wheres = append(wheres, col+" = "+value)
			}
		}
		if action == "DELETE" {
			result = fmt.Sprintf("DELETE FROM %s WHERE %s LIMIT 1", table, strings.Join(wheres, " AND "))
			break
		}
		sets := []string{}
		for _, key := range after.Keys() {
			col, err := Identifier(key)
			if err != nil {
				return fail(err)
			}
			value, err := literal(after[key], e.RowEncodingVersion)
			if err != nil {
				return fail(err)
			}
			sets = append(sets, col+" = "+value)
		}
		result = fmt.Sprintf("UPDATE %s SET %s WHERE %s LIMIT 1", table, strings.Join(sets, ", "), strings.Join(wheres, " AND "))
	default:
		return fail(fmt.Errorf("unknown action %q", e.Action))
	}
	return result, nil
}

func literal(v rowdata.Value, version int) (string, error) {
	if err := v.Validate(); err != nil {
		return "", err
	}
	hexLiteral := func(data []byte) string { return "X'" + hex.EncodeToString(data) + "'" }
	switch v.Type {
	case "null":
		return "NULL", nil
	case "integer", "unsigned", "number", "decimal", "float", "bool":
		return v.Value, nil
	case "timestamp":
		return "FROM_UNIXTIME(" + v.Value + ")", nil
	case "binary":
		data, _ := base64.StdEncoding.DecodeString(v.Value)
		return hexLiteral(data), nil
	case "text_bytes":
		data, _ := base64.StdEncoding.DecodeString(v.Value)
		return "CONVERT(" + hexLiteral(data) + " USING " + v.Charset + ")", nil
	case "text":
		// V2 always carries a charset. Hex conversion is independent of sql_mode,
		// including NO_BACKSLASH_ESCAPES, and of the connection character set.
		if version >= 2 || strings.ContainsAny(v.Value, "\\\x00\n\r\x1a") || hasNonASCII(v.Value) {
			return "CONVERT(" + hexLiteral([]byte(v.Value)) + " USING " + v.Charset + ")", nil
		}
		return "'" + strings.ReplaceAll(v.Value, "'", "''") + "'", nil
	case "json":
		return "CAST(CONVERT(" + hexLiteral([]byte(v.Value)) + " USING utf8mb4) AS JSON)", nil
	case "temporal":
		return "'" + v.Value + "'", nil // Validate permits only temporal characters.
	}
	return "", fmt.Errorf("unsupported SQL value")
}

func hasNonASCII(s string) bool {
	for _, b := range []byte(s) {
		if b > 127 {
			return true
		}
	}
	return false
}
