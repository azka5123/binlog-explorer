package parser

import (
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"binlog-explorer/rowdata"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

// Supply signedness before decoding; late conversion cannot repair a uint64
// already interpreted as a negative int64. Full table-map metadata takes priority.
func prepareTableMetadata(table *replication.TableMapEvent, cols []Column) error {
	if table.ColumnCount != uint64(len(cols)) || len(table.ColumnType) != len(cols) {
		return fmt.Errorf("table %s.%s: binlog and current column metadata differ (binlog columns: %d, type entries: %d, schema columns: %d); historical schema is required", table.Schema, table.Table, table.ColumnCount, len(table.ColumnType), len(cols))
	}
	if names := table.ColumnNameString(); len(names) > 0 {
		if len(names) != len(cols) {
			return fmt.Errorf("binlog column names differ from schema")
		}
		for i := range cols {
			if names[i] != cols[i].Name {
				return fmt.Errorf("binlog column names differ from schema")
			}
		}
	}
	for i, col := range cols {
		if !compatibleType(table.ColumnType[i], col.DataType) {
			return fmt.Errorf("column %q: binlog type differs from schema; historical schema is required", col.Name)
		}
		if len(table.ColumnMeta) != len(cols) || !compatibleParameters(table.ColumnType[i], table.ColumnMeta[i], col.ColumnType) {
			return fmt.Errorf("column %q: binlog precision/parameters differ from schema; historical schema is required", col.Name)
		}
	}
	// FULL metadata is independent evidence: reject conflicting signedness and
	// key order instead of silently preferring the current target definition.
	if unsigned := table.UnsignedMap(); unsigned != nil {
		for i, col := range cols {
			if table.IsNumericColumn(i) && unsigned[i] != strings.Contains(strings.ToLower(col.ColumnType), "unsigned") {
				return fmt.Errorf("column %q: binlog signedness differs from schema", col.Name)
			}
		}
	}
	if len(table.PrimaryKey) > 0 {
		keyCount := 0
		for _, col := range cols {
			if col.PKOrdinal > 0 {
				keyCount++
			}
		}
		if len(table.PrimaryKey) != keyCount {
			return fmt.Errorf("binlog primary key differs from schema")
		}
		for ordinal, index := range table.PrimaryKey {
			if index >= uint64(len(cols)) || cols[index].PKOrdinal != ordinal+1 || (ordinal < len(table.PrimaryKeyPrefix) && table.PrimaryKeyPrefix[ordinal] != 0) {
				return fmt.Errorf("binlog primary key order/prefix differs from schema")
			}
		}
	}
	if table.UnsignedMap() == nil {
		numericCount := 0
		for i := range cols {
			if table.IsNumericColumn(i) {
				numericCount++
			}
		}
		bitmap := make([]byte, (numericCount+7)/8)
		bit := 0
		for i, col := range cols {
			if table.IsNumericColumn(i) {
				if strings.Contains(strings.ToLower(col.ColumnType), "unsigned") {
					bitmap[bit/8] |= 0x80 >> (bit % 8)
				}
				bit++
			}
		}
		table.SignednessBitmap = bitmap
	}
	return nil
}

// Parameters available in MINIMAL table maps can still disprove a live schema.
// They cannot establish historical names or distinguish all string charsets.
func compatibleParameters(kind byte, meta uint16, columnType string) bool {
	parameters := []int{}
	if start := strings.IndexByte(columnType, '('); start >= 0 {
		end := strings.IndexByte(columnType[start:], ')')
		if end < 0 {
			return false
		}
		for _, part := range strings.Split(columnType[start+1:start+end], ",") {
			value, err := strconv.Atoi(strings.TrimSpace(part))
			if err != nil {
				break // ENUM/SET labels are not numeric parameters.
			}
			parameters = append(parameters, value)
		}
	}
	switch kind {
	case mysql.MYSQL_TYPE_NEWDECIMAL:
		return len(parameters) == 2 && parameters[0] == int(meta>>8) && parameters[1] == int(meta&255)
	case mysql.MYSQL_TYPE_BIT:
		return len(parameters) == 1 && parameters[0] == int((meta>>8)*8+meta&255)
	case mysql.MYSQL_TYPE_TIMESTAMP2, mysql.MYSQL_TYPE_DATETIME2, mysql.MYSQL_TYPE_TIME2:
		precision := 0
		if len(parameters) > 0 {
			precision = parameters[0]
		}
		return precision == int(meta)
	}
	return true
}

func compatibleType(kind byte, dataType string) bool {
	switch kind {
	case mysql.MYSQL_TYPE_TINY:
		return dataType == "tinyint"
	case mysql.MYSQL_TYPE_SHORT:
		return dataType == "smallint"
	case mysql.MYSQL_TYPE_INT24:
		return dataType == "mediumint"
	case mysql.MYSQL_TYPE_LONG:
		return dataType == "int" || dataType == "integer"
	case mysql.MYSQL_TYPE_LONGLONG:
		return dataType == "bigint"
	case mysql.MYSQL_TYPE_NEWDECIMAL:
		return dataType == "decimal" || dataType == "numeric"
	case mysql.MYSQL_TYPE_FLOAT:
		return dataType == "float"
	case mysql.MYSQL_TYPE_DOUBLE:
		return dataType == "double"
	case mysql.MYSQL_TYPE_BIT:
		return dataType == "bit"
	case mysql.MYSQL_TYPE_TIMESTAMP, mysql.MYSQL_TYPE_TIMESTAMP2:
		return dataType == "timestamp"
	case mysql.MYSQL_TYPE_DATETIME, mysql.MYSQL_TYPE_DATETIME2:
		return dataType == "datetime"
	case mysql.MYSQL_TYPE_DATE:
		return dataType == "date"
	case mysql.MYSQL_TYPE_TIME, mysql.MYSQL_TYPE_TIME2:
		return dataType == "time"
	case mysql.MYSQL_TYPE_YEAR:
		return dataType == "year"
	case mysql.MYSQL_TYPE_JSON:
		return dataType == "json"
	case mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_VAR_STRING:
		return dataType == "varchar" || dataType == "varbinary"
	case mysql.MYSQL_TYPE_STRING:
		return dataType == "char" || dataType == "binary" || dataType == "enum" || dataType == "set"
	case mysql.MYSQL_TYPE_BLOB:
		return strings.HasSuffix(dataType, "blob") || strings.HasSuffix(dataType, "text")
	}
	return false // Geometry/vector/partial JSON need separate decoding support.
}

func encodeRow(cols []Column, values []any) (string, error) {
	if len(cols) != len(values) {
		return "", fmt.Errorf("incomplete row image")
	}
	row := rowdata.Row{}
	for i, col := range cols {
		if _, exists := row[col.Name]; exists {
			return "", fmt.Errorf("duplicate column name")
		}
		value, err := encodeValue(col, values[i])
		if err != nil {
			return "", fmt.Errorf("column %q: %w", col.Name, err)
		}
		row[col.Name] = value
	}
	return rowdata.Encode(row)
}

func encodeValue(col Column, value any) (rowdata.Value, error) {
	if value == nil {
		return rowdata.Value{Type: "null"}, nil
	}
	stringValue := func() (string, bool) {
		switch v := value.(type) {
		case string:
			return v, true
		case []byte:
			return string(v), true
		}
		return "", false
	}
	switch col.DataType {
	case "decimal", "numeric":
		v, ok := stringValue()
		if !ok {
			return rowdata.Value{}, fmt.Errorf("decimal must be decoded as an exact string")
		}
		return rowdata.Numeric("decimal", v)
	case "binary", "varbinary", "tinyblob", "blob", "mediumblob", "longblob":
		v, ok := stringValue()
		if !ok {
			return rowdata.Value{}, fmt.Errorf("binary value has unexpected type")
		}
		return rowdata.Binary([]byte(v)), nil
	case "char", "varchar", "tinytext", "text", "mediumtext", "longtext":
		v, ok := stringValue()
		if !ok || col.Charset == "" {
			return rowdata.Value{}, fmt.Errorf("text charset/value metadata is unavailable")
		}
		if strings.HasPrefix(col.Charset, "utf8") && !utf8.ValidString(v) {
			return rowdata.Value{}, fmt.Errorf("invalid UTF-8 text bytes")
		}
		return rowdata.Text(v, col.Charset), nil
	case "json":
		v, ok := stringValue()
		if !ok {
			return rowdata.Value{}, fmt.Errorf("partial/unsupported JSON value")
		}
		if v == "" {
			v = "null"
		} // go-mysql represents logged JSON null as empty bytes.
		result := rowdata.Value{Type: "json", Value: v}
		return result, result.Validate()
	case "timestamp":
		v, ok := stringValue()
		if !ok {
			return rowdata.Value{}, fmt.Errorf("timestamp must be decoded in UTC")
		}
		if strings.HasPrefix(v, "0000-00-00") {
			return rowdata.Value{Type: "temporal", Value: v}, nil
		}
		t, err := time.ParseInLocation("2006-01-02 15:04:05.999999", v, time.UTC)
		if err != nil {
			return rowdata.Value{}, fmt.Errorf("invalid timestamp")
		}
		return rowdata.Numeric("timestamp", fmt.Sprintf("%d.%06d", t.Unix(), t.Nanosecond()/1000))
	case "date", "datetime", "time":
		v, ok := stringValue()
		if !ok {
			return rowdata.Value{}, fmt.Errorf("unexpected temporal value")
		}
		result := rowdata.Value{Type: "temporal", Value: v}
		return result, result.Validate()
	}
	rv := reflect.ValueOf(value)
	if (col.DataType == "bit" || col.DataType == "set") && rv.Kind() == reflect.Int64 {
		return rowdata.Numeric("unsigned", strconv.FormatUint(uint64(rv.Int()), 10))
	}
	switch rv.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rowdata.Numeric("integer", strconv.FormatInt(rv.Int(), 10))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return rowdata.Numeric("unsigned", strconv.FormatUint(rv.Uint(), 10))
	case reflect.Float32, reflect.Float64:
		// FLOAT columns compare as double in predicates. Preserve the exact float32
		// expanded to float64; a short "0.1" would not match the stored FLOAT value.
		return rowdata.Numeric("float", strconv.FormatFloat(rv.Float(), 'g', -1, 64))
	}
	return rowdata.Value{}, fmt.Errorf("unsupported decoded value type")
}
