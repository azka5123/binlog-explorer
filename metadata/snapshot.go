package metadata

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"sort"

	"binlog-explorer/rowdata"
)

const MaxSnapshotBytes = 1024 * 1024

type TableMap struct {
	Types    []byte   `json:"types"`
	Meta     []uint16 `json:"meta"`
	Nullable []byte   `json:"nullable"`
}

// Snapshot is immutable once attached to an event. Readers share instances to
// keep memory bounded when many events use the same decoding definition.
type Snapshot struct {
	Version  int      `json:"version"`
	Columns  []Column `json:"columns"`
	TableMap TableMap `json:"table_map"`
}

func (s Snapshot) Validate() error {
	if s.Version != 1 || len(s.Columns) > 1024 {
		return fmt.Errorf("unsupported or oversized schema snapshot")
	}
	if err := Validate(s.Columns); err != nil {
		return err
	}
	n := len(s.Columns)
	if len(s.TableMap.Types) != n || len(s.TableMap.Meta) != n || len(s.TableMap.Nullable) != (n+7)/8 {
		return fmt.Errorf("snapshot table map is incomplete")
	}
	return nil
}

func (s Snapshot) Canonical() (string, string, error) {
	if err := s.Validate(); err != nil {
		return "", "", err
	}
	b, err := json.Marshal(s)
	if err != nil || len(b) > MaxSnapshotBytes {
		return "", "", fmt.Errorf("schema snapshot exceeds size limit")
	}
	hash := sha256.Sum256(b)
	return string(b), hex.EncodeToString(hash[:]), nil
}

// StrictJSON rejects duplicate fields at every depth, unknown fields, trailing
// input and excessive nesting. Metadata errors never echo supplied JSON.
func StrictJSON(raw []byte, out any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	var visit func(int) error
	visit = func(depth int) error {
		if depth > 32 {
			return fmt.Errorf("metadata JSON nesting limit exceeded")
		}
		token, err := dec.Token()
		if err != nil {
			return fmt.Errorf("invalid metadata JSON")
		}
		delim, ok := token.(json.Delim)
		if !ok {
			return nil
		}
		if delim == '{' {
			keys := map[string]bool{}
			for dec.More() {
				token, err := dec.Token()
				if err != nil {
					return fmt.Errorf("invalid metadata JSON")
				}
				key, ok := token.(string)
				if !ok || keys[key] {
					return fmt.Errorf("duplicate/invalid metadata JSON field")
				}
				keys[key] = true
				if err := visit(depth + 1); err != nil {
					return err
				}
			}
		} else if delim == '[' {
			for dec.More() {
				if err := visit(depth + 1); err != nil {
					return err
				}
			}
		} else {
			return fmt.Errorf("invalid metadata JSON")
		}
		if _, err := dec.Token(); err != nil {
			return fmt.Errorf("invalid metadata JSON")
		}
		return nil
	}
	if err := visit(0); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return fmt.Errorf("trailing metadata JSON")
	}
	dec = json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("unknown or invalid metadata JSON field")
	}
	return nil
}

func DecodeSnapshot(raw string) (Snapshot, error) {
	var s Snapshot
	if len(raw) > MaxSnapshotBytes {
		return s, fmt.Errorf("schema snapshot exceeds size limit")
	}
	if err := StrictJSON([]byte(raw), &s); err != nil {
		return s, err
	}
	if err := s.Validate(); err != nil {
		return s, err
	}
	// Explicit fields distinguish a declared false flag from missing metadata.
	var fields struct {
		Columns []map[string]json.RawMessage `json:"columns"`
	}
	if err := json.Unmarshal([]byte(raw), &fields); err != nil {
		return s, fmt.Errorf("invalid snapshot columns")
	}
	for _, col := range fields.Columns {
		for _, key := range []string{"name", "data_type", "column_type", "charset", "collation", "nullable", "generated", "pk_ordinal"} {
			if len(col[key]) == 0 || string(col[key]) == "null" {
				return s, fmt.Errorf("snapshot column field %s is required", key)
			}
		}
	}
	return s, nil
}

func (s Snapshot) MatchTarget(cols []Column) error {
	if err := s.Validate(); err != nil {
		return err
	}
	a, _ := json.Marshal(s.Columns)
	b, _ := json.Marshal(cols)
	if !bytes.Equal(a, b) {
		return fmt.Errorf("target definition differs from decoding snapshot (column order/type/charset/collation/generated/nullable/key)")
	}
	return nil
}

func (s Snapshot) CheckRow(raw string, version int) error {
	row, err := rowdata.Decode(raw, version)
	if err != nil {
		return err
	}
	if len(row) != len(s.Columns) {
		return fmt.Errorf("recorded columns differ from decoding snapshot")
	}
	for _, col := range s.Columns {
		if _, ok := row[col.Name]; !ok {
			return fmt.Errorf("snapshot column %q is absent from row", col.Name)
		}
	}
	return nil
}

type KeyPart struct {
	Column string        `json:"column"`
	Value  rowdata.Value `json:"value"`
}

func KeyJSON(cols []Column, raw string, version int) (string, error) {
	if raw == "" {
		return "", nil
	}
	row, err := rowdata.Decode(raw, version)
	if err != nil {
		return "", err
	}
	keyCols := []Column{}
	for _, col := range cols {
		if col.PKOrdinal > 0 {
			keyCols = append(keyCols, col)
		}
	}
	sort.Slice(keyCols, func(i, j int) bool { return keyCols[i].PKOrdinal < keyCols[j].PKOrdinal })
	parts := []KeyPart{}
	for _, col := range keyCols {
		v, ok := row[col.Name]
		if !ok || v.Type == "null" {
			return "", fmt.Errorf("key column %q is absent/NULL", col.Name)
		}
		parts = append(parts, KeyPart{col.Name, v})
	}
	b, err := json.Marshal(parts)
	return string(b), err
}

// KeyFilterJSON turns a recorded ordered key into the complete typed object
// accepted by investigation filters, preserving exact values and charsets.
func KeyFilterJSON(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	var parts []KeyPart
	if err := StrictJSON([]byte(raw), &parts); err != nil {
		return "", err
	}
	if len(parts) == 0 {
		return "", nil
	}
	row := rowdata.Row{}
	for _, part := range parts {
		if _, duplicate := row[part.Column]; duplicate || part.Value.Type == "null" {
			return "", fmt.Errorf("invalid recorded primary key")
		}
		row[part.Column] = part.Value
	}
	return rowdata.Encode(row)
}
