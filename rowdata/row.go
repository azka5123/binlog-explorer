// Package rowdata preserves row values independently of SQL and presentation.
package rowdata

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

const CurrentVersion = 2

// Value uses strings for exact numbers and base64 for binary/non-UTF8 text.
type Value struct {
	Type    string `json:"type"`
	Value   string `json:"value,omitempty"`
	Charset string `json:"charset,omitempty"`
}

type Row map[string]Value

var numberPattern = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)
var charsetPattern = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_]*$`)
var temporalPattern = regexp.MustCompile(`^-?[0-9][0-9: .-]*$`)
var timestampPattern = regexp.MustCompile(`^[0-9]+(\.[0-9]{1,6})?$`)

func Numeric(kind, value string) (Value, error) {
	v := Value{Type: kind, Value: value}
	return v, v.Validate()
}
func Text(value, charset string) Value {
	if charset == "" {
		charset = "utf8mb4"
	}
	if (charset == "utf8mb4" || charset == "utf8mb3" || charset == "utf8" || charset == "ascii") && utf8.ValidString(value) {
		return Value{Type: "text", Value: value, Charset: charset}
	}
	return Value{Type: "text_bytes", Value: base64.StdEncoding.EncodeToString([]byte(value)), Charset: charset}
}
func Binary(value []byte) Value {
	return Value{Type: "binary", Value: base64.StdEncoding.EncodeToString(value)}
}

func (v Value) Validate() error {
	if v.Type != "text" && v.Type != "text_bytes" && v.Charset != "" {
		return fmt.Errorf("charset is only valid for text")
	}
	switch v.Type {
	case "null":
		if v.Value != "" {
			return fmt.Errorf("NULL must not contain a value")
		}
	case "integer":
		if _, err := strconv.ParseInt(v.Value, 10, 64); err != nil {
			return fmt.Errorf("invalid signed integer")
		}
	case "unsigned":
		if _, err := strconv.ParseUint(v.Value, 10, 64); err != nil {
			return fmt.Errorf("invalid unsigned integer")
		}
	case "number", "decimal":
		if !numberPattern.MatchString(v.Value) {
			return fmt.Errorf("invalid %s literal", v.Type)
		}
	case "timestamp":
		if !timestampPattern.MatchString(v.Value) {
			return fmt.Errorf("invalid timestamp literal")
		}
		seconds := strings.SplitN(v.Value, ".", 2)[0]
		if _, err := strconv.ParseInt(seconds, 10, 64); err != nil {
			return fmt.Errorf("timestamp out of range")
		}
	case "float":
		f, err := strconv.ParseFloat(v.Value, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || !numberPattern.MatchString(v.Value) {
			return fmt.Errorf("invalid finite float")
		}
	case "bool":
		if v.Value != "0" && v.Value != "1" {
			return fmt.Errorf("invalid boolean")
		}
	case "text", "text_bytes":
		if !charsetPattern.MatchString(v.Charset) {
			return fmt.Errorf("invalid text charset")
		}
		if v.Type == "text" && !utf8.ValidString(v.Value) {
			return fmt.Errorf("text is not valid UTF-8")
		}
		if v.Type == "text" {
			if v.Charset != "utf8mb4" && v.Charset != "utf8mb3" && v.Charset != "utf8" && v.Charset != "ascii" {
				return fmt.Errorf("non-UTF8 text requires text_bytes encoding")
			}
			if v.Charset == "ascii" {
				for _, b := range []byte(v.Value) {
					if b > 127 {
						return fmt.Errorf("invalid ASCII text")
					}
				}
			}
		}
		if v.Type == "text_bytes" {
			if _, err := base64.StdEncoding.Strict().DecodeString(v.Value); err != nil {
				return fmt.Errorf("invalid text base64")
			}
		}
	case "binary":
		if _, err := base64.StdEncoding.Strict().DecodeString(v.Value); err != nil {
			return fmt.Errorf("invalid binary base64")
		}
	case "json":
		if !utf8.ValidString(v.Value) || !json.Valid([]byte(v.Value)) {
			return fmt.Errorf("invalid JSON value")
		}
	case "temporal":
		if !temporalPattern.MatchString(v.Value) {
			return fmt.Errorf("invalid temporal value")
		}
	default:
		return fmt.Errorf("unsupported row value type %q", v.Type)
	}
	return nil
}

func (r Row) Keys() []string {
	keys := make([]string, 0, len(r))
	for key := range r {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func Encode(r Row) (string, error) {
	if len(r) == 0 {
		return "", fmt.Errorf("empty row image")
	}
	for _, key := range r.Keys() {
		if key == "" || strings.ContainsRune(key, 0) || !utf8.ValidString(key) {
			return "", fmt.Errorf("invalid column name")
		}
		if err := r[key].Validate(); err != nil {
			return "", fmt.Errorf("column %q: %w", key, err)
		}
	}
	b, err := json.Marshal(r)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// Decode rejects duplicate keys, trailing JSON, unsupported versions and empty
// images. UseNumber preserves legacy numbers instead of coercing to float64.
func Decode(raw string, version int) (Row, error) {
	if !utf8.ValidString(raw) {
		return nil, fmt.Errorf("row JSON is not valid UTF-8")
	}
	if version == 0 {
		version = 1
	} // Old Go callers predate the metadata field.
	if version != 1 && version != CurrentVersion {
		return nil, fmt.Errorf("unsupported row encoding version %d", version)
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.UseNumber()
	token, err := dec.Token()
	if err != nil || token != json.Delim('{') {
		return nil, fmt.Errorf("row image must be a JSON object")
	}
	row := Row{}
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := token.(string)
		if !ok || key == "" || strings.ContainsRune(key, 0) {
			return nil, fmt.Errorf("invalid column name")
		}
		if _, exists := row[key]; exists {
			return nil, fmt.Errorf("duplicate column %q", key)
		}
		var value Value
		if version == 1 {
			var legacy any
			if err := dec.Decode(&legacy); err != nil {
				return nil, err
			}
			switch v := legacy.(type) {
			case nil:
				value.Type = "null"
			case json.Number:
				value = Value{Type: "number", Value: v.String()}
			case string:
				value = Text(v, "utf8mb4")
			case bool:
				value.Type = "bool"
				if v {
					value.Value = "1"
				} else {
					value.Value = "0"
				}
			default:
				return nil, fmt.Errorf("column %q: unsupported legacy value", key)
			}
		} else {
			var cell json.RawMessage
			if err := dec.Decode(&cell); err != nil {
				return nil, err
			}
			// Typed cells are also strict: duplicate fields cannot override a type/value.
			fields, err := strictCell(cell)
			if err != nil {
				return nil, fmt.Errorf("column %q: %w", key, err)
			}
			value = Value{Type: fields["type"], Value: fields["value"], Charset: fields["charset"]}
		}
		if err := value.Validate(); err != nil {
			return nil, fmt.Errorf("column %q: %w", key, err)
		}
		row[key] = value
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return nil, fmt.Errorf("trailing data after row image")
	}
	if len(row) == 0 {
		return nil, fmt.Errorf("empty row image")
	}
	return row, nil
}

func strictCell(raw []byte) (map[string]string, error) {
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	token, err := dec.Token()
	if err != nil || token != json.Delim('{') {
		return nil, fmt.Errorf("typed value must be an object")
	}
	fields := map[string]string{}
	for dec.More() {
		token, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key := token.(string)
		if key != "type" && key != "value" && key != "charset" {
			return nil, fmt.Errorf("unknown value field %q", key)
		}
		if _, exists := fields[key]; exists {
			return nil, fmt.Errorf("duplicate value field %q", key)
		}
		token, err = dec.Token()
		if err != nil {
			return nil, err
		}
		value, ok := token.(string)
		if !ok {
			return nil, fmt.Errorf("value fields must be strings")
		}
		fields[key] = value
	}
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	return fields, nil
}

func SameColumns(a, b Row) bool {
	if len(a) != len(b) {
		return false
	}
	for key := range a {
		if _, ok := b[key]; !ok {
			return false
		}
	}
	return true
}

// Display is shared by CLI/TUI so numeric precision and type changes stay visible.
func (v Value) Display() string {
	switch v.Type {
	case "null":
		return "NULL"
	case "text":
		return strconv.Quote(v.Value)
	case "text_bytes":
		data, _ := base64.StdEncoding.DecodeString(v.Value)
		return fmt.Sprintf("%s bytes %x", v.Charset, data)
	case "binary":
		data, _ := base64.StdEncoding.DecodeString(v.Value)
		return fmt.Sprintf("binary %x", data)
	case "bool":
		if v.Value == "1" {
			return "true"
		}
		return "false"
	case "timestamp":
		parts := strings.SplitN(v.Value, ".", 2)
		seconds, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			return v.Value
		}
		var nanos int
		if len(parts) == 2 {
			padded := parts[1] + strings.Repeat("0", 9-len(parts[1]))
			nanos, _ = strconv.Atoi(padded)
		}
		return time.Unix(seconds, int64(nanos)).UTC().Format("2006-01-02 15:04:05.999999") + " UTC"
	default:
		return v.Value
	}
}

type Difference struct{ Column, Before, After string }

func Diff(before, after Row) []Difference {
	keys := Row{}
	for k := range before {
		keys[k] = Value{}
	}
	for k := range after {
		keys[k] = Value{}
	}
	var differences []Difference
	for _, key := range keys.Keys() {
		a, aOK := before[key]
		b, bOK := after[key]
		if aOK == bOK && a == b {
			continue
		}
		left, right := "(not recorded)", "(not recorded)"
		if aOK {
			left = a.Display()
		}
		if bOK {
			right = b.Display()
		}
		if aOK && bOK && left == right && a.Type != b.Type {
			left += " (" + a.Type + ")"
			right += " (" + b.Type + ")"
		}
		differences = append(differences, Difference{Column: key, Before: left, After: right})
	}
	return differences
}
