package sqlgen_test

import (
	"binlog-explorer/executor"
	"binlog-explorer/operations"
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"binlog-explorer/parser"
	"binlog-explorer/rowdata"
	"binlog-explorer/sqlgen"
	"binlog-explorer/store"
	_ "github.com/go-sql-driver/mysql"
)

// Opt-in: this suite creates fresh databases on a dedicated disposable MySQL.
// It never uses config.yaml or an application's existing schema.
func TestMySQLBinlogReplayAndUndoExactValues(t *testing.T) {
	dsn := os.Getenv("BINLOG_EXPLORER_TEST_DSN")
	if dsn == "" {
		t.Skip("set BINLOG_EXPLORER_TEST_DSN for a disposable ROW/FULL MySQL")
	}
	dir := os.Getenv("BINLOG_EXPLORER_TEST_BINLOG_DIR")
	if dir == "" {
		t.Fatal("BINLOG_EXPLORER_TEST_BINLOG_DIR is required")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.Exec(query, args...); err != nil {
			t.Fatal(err)
		}
	}
	var version, format, image string
	if err := db.QueryRow("SELECT VERSION(), @@binlog_format, @@binlog_row_image").Scan(&version, &format, &image); err != nil {
		t.Fatal(err)
	}
	if format != "ROW" || image != "FULL" {
		t.Fatal("integration server must use ROW/FULL")
	}
	t.Logf("MySQL %s; binlog %s/%s", version, format, image)
	for _, name := range []string{"stage2_binlog_source", "stage2_binlog_target"} {
		exec("CREATE DATABASE `" + name + "` CHARACTER SET utf8mb4 COLLATE utf8mb4_bin")
		name := name
		t.Cleanup(func() { db.Exec("DROP DATABASE `" + name + "`") })
	}
	table := `(
	 id BIGINT UNSIGNED PRIMARY KEY, signed_value BIGINT, amount DECIMAL(65,30), nullable_value INT NULL,
	 note LONGTEXT CHARACTER SET utf8mb4 COLLATE utf8mb4_bin, payload LONGBLOB,
	 latin_text TEXT CHARACTER SET latin1 COLLATE latin1_bin, happened TIMESTAMP(6),
	 wall_clock DATETIME(6), duration TIME(6), float_value FLOAT, double_value DOUBLE, flags BIT(64), document JSON
	)`
	exec("CREATE TABLE stage2_binlog_source.exact_values " + table)
	exec("CREATE TABLE stage2_binlog_target.exact_values " + table)
	exec("SET time_zone='+00:00'")
	amount := "12345678901234567890123456789012345.123456789012345678901234567890"
	note := "Halo 世界 🙂 ' \\ \x00\n\r\x1a"
	payload := []byte{0, 0xff, 0x80, '\\', '\'', 0, 0xfe}
	exec(`INSERT INTO stage2_binlog_source.exact_values VALUES (?, ?, ?, NULL, ?, ?, CONVERT(X'e9' USING latin1), '2026-11-09 01:02:03.123456', '2026-11-09 08:02:03.654321', '-12:34:56.123456', 0.1, 0.1, X'ffffffffffffffff', CAST(? AS JSON))`,
		"18446744073709551615", "-9223372036854775808", amount, note, payload, `{"n":18446744073709551615,"nested":{"nil":null,"text":"世界"}}`)
	exec("INSERT INTO stage2_binlog_target.exact_values SELECT * FROM stage2_binlog_source.exact_values")
	snapshot := func(schema string) []string {
		t.Helper()
		rows, err := db.Query(`SELECT CAST(id AS CHAR), CAST(signed_value AS CHAR), CAST(amount AS CHAR),
		 CAST(nullable_value AS CHAR), HEX(note), HEX(payload), HEX(latin_text), CAST(UNIX_TIMESTAMP(happened) AS CHAR),
		 CAST(wall_clock AS CHAR), CAST(duration AS CHAR), CAST(float_value AS CHAR), CAST(double_value AS CHAR),
		 CAST(CAST(flags AS UNSIGNED) AS CHAR), CAST(document AS CHAR) FROM ` + schema + `.exact_values ORDER BY id`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var values []string
		for rows.Next() {
			row := make([]sql.NullString, 14)
			dest := make([]any, len(row))
			for i := range row {
				dest[i] = &row[i]
			}
			if err := rows.Scan(dest...); err != nil {
				t.Fatal(err)
			}
			for _, cell := range row {
				if cell.Valid {
					values = append(values, cell.String)
				} else {
					values = append(values, "<SQL NULL>")
				}
			}
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return values
	}
	baseline := snapshot("stage2_binlog_target")
	exec("FLUSH BINARY LOGS")
	status, err := db.Query("SHOW MASTER STATUS")
	if err != nil {
		t.Fatal(err)
	}
	columns, err := status.Columns()
	if err != nil {
		status.Close()
		t.Fatal(err)
	}
	if !status.Next() {
		status.Close()
		t.Fatal("binlog must be enabled")
	}
	fields := make([]sql.RawBytes, len(columns))
	dest := make([]any, len(fields))
	for i := range fields {
		dest[i] = &fields[i]
	}
	if err := status.Scan(dest...); err != nil {
		status.Close()
		t.Fatal(err)
	}
	file := string(fields[0])
	status.Close()
	// Index an active file after the first update, then resume after growth.
	parser.ClearCache()
	st, err := store.New(filepath.Join(t.TempDir(), "typed-index.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	sourcePath := filepath.Join(dir, file)
	options := parser.ScanOptions{SourceID: "integration", BatchRows: 1}
	exec("UPDATE stage2_binlog_source.exact_values SET note=?, nullable_value=7 WHERE id=18446744073709551615", "B ' \\ \x00 🙂")
	initial, err := parser.ScanFile(sourcePath, db, "synthetic-integration", nil, st, options, nil)
	if err != nil || initial.AddedEvents != 1 || initial.Pending {
		t.Fatalf("active file scan: %+v %v", initial, err)
	}
	saved, err := st.QueryOperationEvents(store.Filter{SourceID: "integration"}, false)
	if err != nil || len(saved) != 1 {
		t.Fatalf("initial indexed rows: %+v %v", saved, err)
	}
	unchanged, err := parser.ScanFile(sourcePath, nil, "unchanged", nil, st, options, nil)
	if err != nil || unchanged.AddedEvents != 0 || !unchanged.Unchanged {
		t.Fatalf("unchanged real binlog: %+v %v", unchanged, err)
	}
	// Two dependent updates, followed by insert/delete: undo must reverse all.
	exec("BEGIN")
	exec("UPDATE stage2_binlog_source.exact_values SET note=?, payload=? WHERE id=18446744073709551615", "C 世界\n", []byte{0xff, 0xfe, 0})
	exec(`INSERT INTO stage2_binlog_source.exact_values SELECT 2, signed_value, amount, nullable_value, note, payload, latin_text, happened, wall_clock, duration, float_value, double_value, flags, document FROM stage2_binlog_source.exact_values WHERE id=18446744073709551615`)
	exec("DELETE FROM stage2_binlog_source.exact_values WHERE id=2")
	exec("COMMIT")
	exec("FLUSH BINARY LOGS")
	resumed, err := parser.ScanFile(sourcePath, db, "synthetic-integration", nil, st, options, nil)
	if err != nil || resumed.AddedEvents != 3 || resumed.Pending {
		t.Fatalf("real binlog resume: %+v %v", resumed, err)
	}
	events, err := st.QueryOperationEvents(store.Filter{SourceID: "integration"}, false)
	if err != nil || len(events) != 4 || !reflect.DeepEqual(saved[0], events[0]) {
		t.Fatalf("resume lost/duplicated/replaced rows: %+v %v", events, err)
	}
	// The backwards-compatible whole-file parser must yield identical images.
	parsed, err := parser.ParseFile(sourcePath, db, "synthetic-integration", nil, nil)
	if err != nil || len(parsed) != len(events) {
		t.Fatalf("full parse parity: %d %v", len(parsed), err)
	}
	for i := range parsed {
		if parsed[i].BeforeJSON != events[i].BeforeJSON || parsed[i].AfterJSON != events[i].AfterJSON {
			t.Fatal("incremental row images differ from full parse")
		}
	}
	first, err := rowdata.Decode(events[0].BeforeJSON, 2)
	if err != nil {
		t.Fatal(err)
	}
	if first["id"].Value != "18446744073709551615" || first["amount"].Value != amount || first["nullable_value"].Type != "null" || first["payload"].Type != "binary" || first["latin_text"].Type != "text_bytes" {
		t.Fatalf("source binlog values lost type/precision: %+v", first)
	}
	mapping := map[string]string{"stage2_binlog_source": "stage2_binlog_target"}
	// Verify that SQL works with backslash escaping disabled and non-UTC sessions.
	exec("SET sql_mode='STRICT_ALL_TABLES,NO_BACKSLASH_ESCAPES'")
	exec("SET time_zone='+07:00'")

	var mode, zone string
	var fk int
	if err := db.QueryRow("SELECT @@SESSION.sql_mode,@@SESSION.time_zone,@@SESSION.foreign_key_checks").Scan(&mode, &zone, &fk); err != nil {
		t.Fatal(err)
	}
	apply := func(reverse bool) {
		t.Helper()
		options := executor.Options{Reverse: reverse, Mapping: mapping}
		groups, err := operations.Prepare(st, len(events), func(i int) store.Event { return events[i] }, options)
		if err != nil || len(groups) != 2 {
			t.Fatalf("persisted source plan: %d %v", len(groups), err)
		}
		report, err := executor.Execute(context.Background(), db, groups, options)
		if err != nil || report.Applied != 4 || report.Committed != 2 || !report.SessionRestored {
			t.Fatalf("transaction execute: %+v %v", report, err)
		}
		var gotMode, gotZone string
		var gotFK int
		if err := db.QueryRow("SELECT @@SESSION.sql_mode,@@SESSION.time_zone,@@SESSION.foreign_key_checks").Scan(&gotMode, &gotZone, &gotFK); err != nil || gotMode != mode || gotZone != zone || gotFK != fk {
			t.Fatalf("session changed: %s %s %d %v", gotMode, gotZone, gotFK, err)
		}
	}
	// A duplicate halfway through the three-row source group rolls back its
	// earlier UPDATE, while the first independent source transaction stays committed.
	exec("INSERT INTO stage2_binlog_target.exact_values SELECT 2, signed_value, amount, nullable_value, note, payload, latin_text, happened, wall_clock, duration, float_value, double_value, flags, document FROM stage2_binlog_target.exact_values WHERE id=18446744073709551615")
	execOptions := executor.Options{Mapping: mapping}
	groups, err := operations.Prepare(st, len(events), func(i int) store.Event { return events[i] }, execOptions)
	if err != nil {
		t.Fatal(err)
	}
	conflict, err := executor.Execute(context.Background(), db, groups, execOptions)
	if err == nil || conflict.Committed != 1 || conflict.Applied != 1 || conflict.RolledBack != 1 || conflict.Groups[1].Reason != "duplicate" {
		t.Fatalf("actual duplicate rollback: %+v %v", conflict, err)
	}
	var revertedNote string
	if err := db.QueryRow("SELECT HEX(note) FROM stage2_binlog_target.exact_values WHERE id=18446744073709551615").Scan(&revertedNote); err != nil {
		t.Fatal(err)
	}
	if !strings.EqualFold(revertedNote, fmt.Sprintf("%x", []byte("B ' \\ \x00 🙂"))) {
		t.Fatal("second group UPDATE escaped rollback")
	}
	exec("DELETE FROM stage2_binlog_target.exact_values WHERE id=2")
	execOptions.Reverse = true
	undoFirst, err := operations.Prepare(st, 1, func(i int) store.Event { return events[0] }, execOptions)
	if err != nil {
		t.Fatal(err)
	}
	if report, err := executor.Execute(context.Background(), db, undoFirst, execOptions); err != nil || report.Applied != 1 {
		t.Fatalf("undo committed first group: %+v %v", report, err)
	}
	apply(false)
	if want, got := snapshot("stage2_binlog_source"), snapshot("stage2_binlog_target"); !reflect.DeepEqual(want, got) {
		t.Fatalf("replay differs from source:\nwant=%q\ngot=%q", want, got)
	}
	apply(true)
	if got := snapshot("stage2_binlog_target"); !reflect.DeepEqual(baseline, got) {
		t.Fatalf("undo did not restore baseline:\nwant=%q\ngot=%q", baseline, got)
	}
	// Identifiers with backticks exercise escaping against the actual server.
	exec("CREATE TABLE stage2_binlog_target.`odd``table` (`odd``column` BIGINT UNSIGNED)")
	typedImage, err := rowdata.Encode(rowdata.Row{"odd`column": {Type: "unsigned", Value: "18446744073709551615"}})
	if err != nil {
		t.Fatal(err)
	}
	query, err := sqlgen.Recover(store.Event{SchemaName: "stage2_binlog_target", TableName: "odd`table", Action: "INSERT", AfterJSON: typedImage, RowEncodingVersion: 2}, nil)
	if err != nil {
		t.Fatal(err)
	}
	exec(query)
	var exact string
	if err := db.QueryRow("SELECT CAST(`odd``column` AS CHAR) FROM stage2_binlog_target.`odd``table`").Scan(&exact); err != nil || exact != "18446744073709551615" {
		t.Fatal(fmt.Errorf("identifier/precision mismatch: %s %v", exact, err))
	}
	if !strings.Contains(version, "5.7") && !strings.Contains(version, "8.0") {
		t.Log("server version differs from the primary 5.7/8.0 validation matrix")
	}
}
