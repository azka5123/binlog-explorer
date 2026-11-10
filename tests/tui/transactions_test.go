package tui_test

import (
	"strings"
	"testing"

	"binlog-explorer/config"
	"binlog-explorer/tests/fixtures"
	"binlog-explorer/tui"
	tea "github.com/charmbracelet/bubbletea"
)

func TestTUITransactionPreviewAndExplicitPartial(t *testing.T) {
	path, _ := fixtures.TransactionIndex(t, "COMMIT")
	cfg := &config.Config{SQLite: config.SQLiteConfig{Path: path}, SourceID: "source"}
	app := tui.NewApp(cfg, "unused")
	m := tui.NewRestoreModel(cfg)
	m.SetSize(180, 90)
	// Event ID field; one event of a two-row source transaction.
	for i := 0; i < 5; i++ {
		m = restoreKeys(m, &app, key(tea.KeyTab))
	}
	m = restoreKeys(m, &app, text("1"), key(tea.KeyTab), key(tea.KeyTab), key(tea.KeyEnter))
	if view := m.Render(); !strings.Contains(view, "filter cuts transaction") {
		t.Fatalf("partial accepted: %s", view)
	}
	m = restoreKeys(m, &app, key(tea.KeyCtrlP), key(tea.KeyEnter))
	if view := m.Render(); !strings.Contains(view, "selected:1/2 partial:true") || !strings.Contains(view, "START TRANSACTION;") {
		t.Fatalf("explicit partial preview: %s", view)
	}
	m = restoreKeys(m, &app, key(tea.KeyCtrlN))
	if view := m.Render(); !strings.Contains(view, "Continue after rollback: true") {
		t.Fatalf("continue choice not visible: %s", view)
	}
}
