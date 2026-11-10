package cmd_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlog-explorer/tests/fixtures"
)

func TestCLITransactionPreviewExportAndPartialChoice(t *testing.T) {
	path, _ := fixtures.TransactionIndex(t, "COMMIT")
	cfg := commandConfig(t, path, nil)
	preview, err := runCommand(t, cfg, "restore", "--source-id", "source")
	if err != nil || !strings.Contains(preview, "START TRANSACTION;") || strings.Index(preview, "event:2") > strings.Index(preview, "event:1") {
		t.Fatalf("transaction undo: %s %v", preview, err)
	}
	partial, err := runCommand(t, cfg, "restore", "--source-id", "source", "--event-id", "1")
	if err == nil || !strings.Contains(partial, "filter cuts transaction") {
		t.Fatalf("partial silently accepted: %s %v", partial, err)
	}
	partial, err = runCommand(t, cfg, "restore", "--source-id", "source", "--event-id", "1", "--allow-partial-transactions")
	if err != nil || !strings.Contains(partial, "selected:1/2 partial:true") {
		t.Fatalf("explicit partial: %s %v", partial, err)
	}
	output := filepath.Join(t.TempDir(), "replay.sql")
	result, err := runCommand(t, cfg, "recover", "--source-id", "source", "--from", "2026-11-08", "--output", output)
	if err != nil {
		t.Fatalf("replay: %s %v", result, err)
	}
	data, err := os.ReadFile(output)
	sql := string(data)
	if err != nil || strings.Index(sql, "event:1") > strings.Index(sql, "event:2") || strings.Count(sql, "START TRANSACTION;") != 1 || strings.Contains(sql, "INSERT IGNORE") || !strings.Contains(sql, "sql_mode=@bex_sql_mode") {
		t.Fatalf("export: %s %v", sql, err)
	}
}

func TestCLIRejectsOpenAndRolledBackBeforeTargetConnection(t *testing.T) {
	for _, close := range []string{"", "ROLLBACK"} {
		path, _ := fixtures.TransactionIndex(t, close)
		cfg := commandConfig(t, path, nil)
		result, err := runCommand(t, cfg, "recover", "--source-id", "source", "--from", "2026-11-08", "--execute", "--allow-partial-transactions")
		if err == nil || !strings.Contains(result, "complete committed supported boundaries") {
			t.Fatalf("ineligible transaction reached target: %s %v", result, err)
		}
	}
}

func TestCLITransactionGenerationFailureDoesNotOmitRowsOrCreateExport(t *testing.T) {
	path, events := fixtures.TransactionIndex(t, "COMMIT")
	cfg := commandConfig(t, path, nil)
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec("UPDATE events SET before_json='invalid JSON' WHERE id=?", events[0].ID); err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(t.TempDir(), "incomplete.sql")
	result, err := runCommand(t, cfg, "restore", "--source-id", "source", "--output", output)
	if err == nil {
		t.Fatalf("generation failure was silently skipped: %s", result)
	}
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Fatal("failed transaction generation created an incomplete export")
	}
}
