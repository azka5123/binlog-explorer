// Package metadata reads table definitions without modifying the database.
package metadata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

var ErrNoColumns = errors.New("no visible column metadata")

type Column struct {
	Name       string `json:"name"`
	DataType   string `json:"data_type"`
	ColumnType string `json:"column_type"`
	Charset    string `json:"charset"`
	Collation  string `json:"collation"`
	Nullable   bool   `json:"nullable"`
	Generated  bool   `json:"generated"`
	PKOrdinal  int    `json:"pk_ordinal"`
}

// Load reads columns and ordered PRIMARY metadata in one statement, avoiding
// inconsistent definitions between separate column and key queries.
func Load(db *sql.DB, schema, table string) ([]Column, error) {
	return LoadContext(context.Background(), db, schema, table)
}

type Reader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func LoadContext(ctx context.Context, db Reader, schema, table string) ([]Column, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT c.COLUMN_NAME, c.DATA_TYPE, c.COLUMN_TYPE,
		       COALESCE(c.CHARACTER_SET_NAME, ''), COALESCE(c.COLLATION_NAME, ''),
		       c.IS_NULLABLE, c.EXTRA, COALESCE(k.ORDINAL_POSITION, 0)
		FROM information_schema.columns c
		LEFT JOIN information_schema.key_column_usage k
		  ON k.TABLE_SCHEMA = c.TABLE_SCHEMA AND k.TABLE_NAME = c.TABLE_NAME
		 AND k.COLUMN_NAME = c.COLUMN_NAME AND k.CONSTRAINT_NAME = 'PRIMARY'
		WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ?
		ORDER BY c.ORDINAL_POSITION`, schema, table)
	if err != nil {
		return nil, fmt.Errorf("lookup columns for %s.%s failed", schema, table)
	}
	defer rows.Close()
	var cols []Column
	for rows.Next() {
		var col Column
		var nullable, extra string
		if err := rows.Scan(&col.Name, &col.DataType, &col.ColumnType, &col.Charset, &col.Collation, &nullable, &extra, &col.PKOrdinal); err != nil {
			return nil, fmt.Errorf("read metadata for %s.%s failed", schema, table)
		}
		if nullable != "YES" && nullable != "NO" {
			return nil, fmt.Errorf("nullable metadata for %s.%s is unavailable", schema, table)
		}
		col.Nullable = nullable == "YES"
		extra = strings.ToUpper(extra)
		col.Generated = strings.Contains(extra, "VIRTUAL GENERATED") || strings.Contains(extra, "STORED GENERATED")
		cols = append(cols, col)
	}
	if rows.Err() != nil {
		return nil, fmt.Errorf("read metadata for %s.%s failed", schema, table)
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("%w for %s.%s: check schema_mapping and MySQL metadata permissions", ErrNoColumns, schema, table)
	}
	if err := Validate(cols); err != nil {
		return nil, fmt.Errorf("metadata for %s.%s: %w", schema, table, err)
	}
	return cols, nil
}

func Validate(cols []Column) error {
	if len(cols) == 0 {
		return fmt.Errorf("empty column metadata")
	}
	names, keys := map[string]bool{}, map[int]bool{}
	for _, col := range cols {
		if col.Name == "" || names[col.Name] || col.DataType == "" || col.ColumnType == "" || col.PKOrdinal < 0 {
			return fmt.Errorf("invalid or duplicate column metadata")
		}
		names[col.Name] = true
		if col.PKOrdinal > 0 {
			if keys[col.PKOrdinal] || col.Nullable || col.Generated {
				return fmt.Errorf("invalid primary key metadata")
			}
			keys[col.PKOrdinal] = true
		}
	}
	for i := 1; i <= len(keys); i++ {
		if !keys[i] {
			return fmt.Errorf("primary key order is incomplete")
		}
	}
	return nil
}
