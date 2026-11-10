package sqlgen

import (
	"fmt"
	"strings"

	"binlog-explorer/metadata"
	"binlog-explorer/rowdata"
	"binlog-explorer/store"
)

// StateProbe observes the intended row post-state after a failed group has been
// rolled back. It cannot prove source transaction idempotency. No PK means no
// probe, because an identical row elsewhere cannot establish row identity.
func StateProbe(e store.Event, cols []metadata.Column, mapping map[string]string, reverse bool) (query string, expectPresent bool, err error) {
	if err = CheckTarget(e, cols); err != nil {
		return "", false, err
	}
	raw := e.AfterJSON
	expectPresent = true
	if e.Action == "DELETE" {
		raw = e.BeforeJSON
		expectPresent = false
	}
	if reverse {
		switch e.Action {
		case "INSERT":
			raw = e.AfterJSON
			expectPresent = false
		case "DELETE", "UPDATE":
			raw = e.BeforeJSON
			expectPresent = true
		}
	}
	row, err := rowdata.Decode(raw, e.RowEncodingVersion)
	if err != nil {
		return "", false, err
	}
	keyCount := 0
	for _, col := range cols {
		if col.PKOrdinal > 0 {
			keyCount++
		}
	}
	if keyCount == 0 {
		return "", false, nil
	}
	schema := e.SchemaName
	if mapped := mapping[schema]; mapped != "" {
		schema = mapped
	}
	s, err := Identifier(schema)
	if err != nil {
		return "", false, err
	}
	table, err := Identifier(e.TableName)
	if err != nil {
		return "", false, err
	}
	where := []string{}
	for _, col := range cols {
		if !expectPresent && col.PKOrdinal == 0 {
			continue
		}
		name, err := Identifier(col.Name)
		if err != nil {
			return "", false, err
		}
		value := row[col.Name]
		if value.Type == "null" {
			where = append(where, name+" IS NULL")
			continue
		}
		literal, err := literal(value, e.RowEncodingVersion)
		if err != nil {
			return "", false, err
		}
		if expectPresent && (value.Type == "text" || value.Type == "text_bytes") {
			where = append(where, "CAST("+name+" AS BINARY) = CAST("+literal+" AS BINARY)")
		} else {
			where = append(where, name+" = "+literal)
		}
	}
	return fmt.Sprintf("SELECT 1 FROM %s.%s WHERE %s LIMIT 1", s, table, strings.Join(where, " AND ")), expectPresent, nil
}
