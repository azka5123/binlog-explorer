package cmd_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"binlog-explorer/cmd"
	"binlog-explorer/config"
	"binlog-explorer/rowdata"
	"binlog-explorer/sqlgen"
	"binlog-explorer/store"
)

func commandIndex(t *testing.T, malformed bool) (string, []store.Event) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	st, err := store.New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	event := func(file, before, after string) store.Event {
		return store.Event{File: file, Pos: 200, Timestamp: time.Date(2026, 11, 9, 1, 0, 0, 0, time.UTC), Action: "UPDATE", SchemaName: "s", TableName: "t", BeforeJSON: before, AfterJSON: after, EventStartPos: 100, RowIndex: 0, RowEncodingVersion: 1, MetadataStatus: "ordered"}
	}
	// Later file finishes first. Its ID must not control recovery order.
	later := event("mysql-bin.000010", `{"value":"B"}`, `{"value":"C"}`)
	if malformed {
		later.BeforeJSON = "invalid JSON"
	}
	if err := st.CommitFile("test-source", later.File, []store.Event{later}, false); err != nil {
		t.Fatal(err)
	}
	earlier := event("mysql-bin.000002", `{"value":"A"}`, `{"value":"B"}`)
	if err := st.CommitFile("test-source", earlier.File, []store.Event{earlier}, false); err != nil {
		t.Fatal(err)
	}
	events, err := st.QueryOperationEvents(store.Filter{}, false)
	if err != nil {
		t.Fatal(err)
	}
	return path, events
}

// Run the real command entry point in an isolated process: Cobra flags and
// os.Exit cannot affect the parent test or another command invocation.
func TestCLIProcess(t *testing.T) {
	if os.Getenv("BINLOG_EXPLORER_CLI_TEST_PROCESS") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			os.Args = append([]string{"binlog-explorer"}, os.Args[i+1:]...)
			cmd.Execute()
			return
		}
	}
	t.Fatal("missing CLI arguments")
}

func runCommand(t *testing.T, cfgPath string, args ...string) (string, error) {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	argv := []string{"-test.run=^TestCLIProcess$", "--", "--config", cfgPath, "--source-id", "test-source"}
	process := exec.CommandContext(ctx, executable, append(argv, args...)...)
	process.Env = append(os.Environ(), "BINLOG_EXPLORER_CLI_TEST_PROCESS=1")
	process.Dir = t.TempDir()
	output, err := process.CombinedOutput()
	return string(output), err
}

func commandConfig(t *testing.T, path string, mapping map[string]string) string {
	t.Helper()
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := config.Save(&config.Config{SQLite: config.SQLiteConfig{Path: path}, SchemaMapping: mapping}, cfgPath); err != nil {
		t.Fatal(err)
	}
	return cfgPath
}

func TestCLIRestorePreviewExportAndReplayUseSourceOrder(t *testing.T) {
	path, events := commandIndex(t, false)
	cfgPath := commandConfig(t, path, nil)
	preview, err := runCommand(t, cfgPath, "restore")
	if err != nil {
		t.Fatalf("restore: %s %v", preview, err)
	}
	undoC := "UPDATE `s`.`t` SET `value` = 'B' WHERE `value` = 'C' LIMIT 1"
	undoB := "UPDATE `s`.`t` SET `value` = 'A' WHERE `value` = 'B' LIMIT 1"
	if strings.Index(preview, undoC) < 0 || strings.Index(preview, undoB) < strings.Index(preview, undoC) {
		t.Fatalf("undo did not produce C → B → A: %s", preview)
	}
	output := filepath.Join(t.TempDir(), "undo.sql")
	if result, err := runCommand(t, cfgPath, "restore", "--output", output); err != nil {
		t.Fatalf("export: %s %v", result, err)
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Index(string(data), undoC) < 0 || strings.Index(string(data), undoB) < strings.Index(string(data), undoC) {
		t.Fatalf("export order differs from preview: %s", data)
	}
	output = filepath.Join(t.TempDir(), "replay.sql")
	if result, err := runCommand(t, cfgPath, "recover", "--from", "2026-11-08", "--output", output); err != nil {
		t.Fatalf("replay: %s %v", result, err)
	}
	data, err = os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	forwardB := "UPDATE `s`.`t` SET `value` = 'B' WHERE `value` = 'A' LIMIT 1"
	forwardC := "UPDATE `s`.`t` SET `value` = 'C' WHERE `value` = 'B' LIMIT 1"
	if strings.Index(string(data), forwardB) < 0 || strings.Index(string(data), forwardC) < strings.Index(string(data), forwardB) {
		t.Fatalf("replay did not produce A → B → C: %s", data)
	}
	preview, err = runCommand(t, cfgPath, "restore", "--event-id", strconv.FormatInt(events[0].ID, 10))
	if err != nil || strings.Contains(preview, undoC) || !strings.Contains(preview, undoB) {
		t.Fatalf("single event restore mismatch: %s %v", preview, err)
	}
}

func TestCLIRestoreSkippedGenerationKeepsCorrectEventID(t *testing.T) {
	path, events := commandIndex(t, true)
	cfgPath := commandConfig(t, path, nil)
	preview, err := runCommand(t, cfgPath, "restore")
	if err != nil {
		t.Fatalf("restore: %s %v", preview, err)
	}
	if !strings.Contains(preview, "-- [1] event id: 2") || events[0].ID != 2 {
		t.Fatalf("preview used skipped event's ID: %s", preview)
	}
	output := filepath.Join(t.TempDir(), "undo.sql")
	if result, err := runCommand(t, cfgPath, "restore", "--output", output); err != nil {
		t.Fatalf("export: %s %v", result, err)
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(data), "-- event:2\n") {
		t.Fatalf("export ID mismatch: %s", data)
	}
}

func TestMigrateCommandRefusesMissingIndex(t *testing.T) {
	path := filepath.Join(t.TempDir(), "missing.db")
	cfgPath := commandConfig(t, path, nil)
	if output, err := runCommand(t, cfgPath, "migrate"); err == nil {
		t.Fatalf("missing index was accepted: %s", output)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("migration created a new database on a misspelled path")
	}
}

func TestCLIUsesSharedTypedSQLAndPreciseDisplay(t *testing.T) {
	path := filepath.Join(t.TempDir(), "typed.db")
	mapping := map[string]string{"s": "mapped`schema"}
	cfgPath := commandConfig(t, path, mapping)
	before, err := rowdata.Encode(rowdata.Row{"n": {Type: "unsigned", Value: "9007199254740992"}, "nullable": {Type: "null"}, "bytes": rowdata.Binary([]byte{0xff, 0}), "text": rowdata.Text("世界🙂", "utf8mb4")})
	if err != nil {
		t.Fatal(err)
	}
	after, err := rowdata.Encode(rowdata.Row{"n": {Type: "unsigned", Value: "9007199254740993"}, "nullable": {Type: "integer", Value: "1"}, "bytes": rowdata.Binary([]byte{0xff, 0}), "text": rowdata.Text("世界🙂", "utf8mb4")})
	if err != nil {
		t.Fatal(err)
	}
	e := store.Event{File: "binlog.000001", Timestamp: time.Date(2026, 11, 9, 1, 0, 0, 0, time.UTC), EventStartPos: 4, SchemaName: "s", TableName: "t", Action: "UPDATE", BeforeJSON: before, AfterJSON: after, RowEncodingVersion: 2, MetadataStatus: "ordered"}
	inserted := e
	inserted.Action, inserted.BeforeJSON, inserted.RowIndex = "INSERT", "", 1
	st, err := store.New(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CommitFile("test-source", e.File, []store.Event{e, inserted}, false); err != nil {
		st.Close()
		t.Fatal(err)
	}
	st.Close()
	for _, reverse := range []bool{false, true} {
		output := filepath.Join(t.TempDir(), "typed.sql")
		args := []string{"recover", "--from", "2026-11-08", "--output", output}
		want, err := sqlgen.Recover(e, mapping)
		if reverse {
			args = []string{"restore", "--output", output}
			want, err = sqlgen.Restore(e, mapping)
		}
		if err != nil {
			t.Fatal(err)
		}
		if result, err := runCommand(t, cfgPath, args...); err != nil {
			t.Fatalf("generate: %s %v", result, err)
		}
		data, err := os.ReadFile(output)
		if err != nil || !strings.Contains(string(data), want+";") {
			t.Fatalf("CLI generator differs from shared SQL: %s %v", data, err)
		}
	}
	output, err := runCommand(t, cfgPath, "list")
	if err != nil || !strings.Contains(output, "9007199254740992") || !strings.Contains(output, "9007199254740993") || !strings.Contains(output, "binary ff00") || !strings.Contains(output, "世界🙂") {
		t.Fatalf("CLI display lost precision/types: %s %v", output, err)
	}
}

func TestCLIScanValidatesWorkersAndReportsPendingCheckpoint(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), "scan.db")
	cfgPath := commandConfig(t, path, nil)
	if err := os.WriteFile(filepath.Join(dir, "binlog.000001"), []byte{0xfe, 'b', 'i', 'n'}, 0600); err != nil {
		t.Fatal(err)
	}
	for _, workers := range []string{"0", "-1"} {
		output, err := runCommand(t, cfgPath, "scan", dir, "--workers", workers)
		if err == nil || !strings.Contains(output, "--workers must be at least 1") {
			t.Fatalf("invalid worker count accepted: %s %v", output, err)
		}
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("invalid worker count created the index")
	}
	// Huge requested count is capped to the number of files, without allocating
	// a huge worker pool. A magic-only active file can checkpoint without MySQL.
	output, err := runCommand(t, cfgPath, "scan", dir, "--workers", "1000000")
	if err != nil || !strings.Contains(output, "pending trailing event") || !strings.Contains(output, "Pending files") {
		t.Fatalf("pending CLI scan: %s %v", output, err)
	}
	st, err := store.New(path)
	if err != nil {
		t.Fatal(err)
	}
	cp, err := st.Checkpoint("test-source", "binlog.000001")
	st.Close()
	if err != nil || cp.NextPos != 4 || cp.EventCount != 0 {
		t.Fatalf("CLI checkpoint: %+v %v", cp, err)
	}
	if output, err := runCommand(t, cfgPath, "scan", dir); err != nil || !strings.Contains(output, "unchanged") {
		t.Fatalf("CLI retry: %s %v", output, err)
	}
	if output, err := runCommand(t, cfgPath, "scan", dir, "--clear"); err == nil || !strings.Contains(output, "complete snapshot") {
		t.Fatalf("clear accepted pending file: %s %v", output, err)
	}
}
