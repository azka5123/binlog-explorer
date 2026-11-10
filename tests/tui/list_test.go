package tui_test

import (
	"strings"
	"testing"

	"binlog-explorer/config"
	"binlog-explorer/store"
	"binlog-explorer/tests/fixtures"
	"binlog-explorer/tui"
	tea "github.com/charmbracelet/bubbletea"
)

func listKey(m tui.ListModel, app *tui.AppModel, msg tea.KeyMsg) (tui.ListModel, tea.Cmd) {
	return m.Update(msg, app)
}
func finishList(t *testing.T, m tui.ListModel, app *tui.AppModel, cmd tea.Cmd) tui.ListModel {
	t.Helper()
	if cmd == nil {
		t.Fatalf("expected async query: %s", m.Render())
	}
	m, _ = m.Update(cmd(), app)
	return m
}
func runListPage(t *testing.T, cfg *config.Config, size string) (tui.ListModel, *tui.AppModel) {
	t.Helper()
	app := tui.NewApp(cfg, "unused")
	m := tui.NewListModel(cfg)
	m.SetSize(320, 100)
	for i := 0; i < 5; i++ {
		m, _ = listKey(m, &app, key(tea.KeyTab))
	}
	m, _ = listKey(m, &app, key(tea.KeyCtrlU))
	m, _ = listKey(m, &app, text(size))
	for i := 0; i < 3; i++ {
		m, _ = listKey(m, &app, key(tea.KeyTab))
	}
	m, cmd := listKey(m, &app, key(tea.KeyEnter))
	if !strings.Contains(m.Render(), "Loading") {
		t.Fatal("query ran synchronously")
	}
	return finishList(t, m, &app, cmd), &app
}

func TestListPagesSelectionDetailAndPartialPreviewPreserveContext(t *testing.T) {
	path, _ := fixtures.TransactionIndex(t, "COMMIT")
	cfg := &config.Config{SQLite: config.SQLiteConfig{Path: path}, SourceID: "source"}
	m, app := runListPage(t, cfg, "1")
	if view := m.Render(); !strings.Contains(view, "Page 1") || !strings.Contains(view, "selected id:1") || strings.Contains(view, "before:") {
		t.Fatalf("summary first page: %s", view)
	}
	m, cmd := listKey(m, app, text("n"))
	m = finishList(t, m, app, cmd)
	if view := m.Render(); !strings.Contains(view, "Page 2") || !strings.Contains(view, "selected id:2") {
		t.Fatalf("page selection: %s", view)
	}
	m, cmd = listKey(m, app, key(tea.KeyEnter))
	m = finishList(t, m, app, cmd)
	if view := m.Render(); !strings.Contains(view, "Event id:2") || !strings.Contains(view, "* note") || strings.Contains(view, "* code") || !strings.Contains(view, "before: 20 [integer]") || !strings.Contains(view, "after : 30 [integer]") {
		t.Fatalf("full detail/diff: %s", view)
	}
	m, cmd = listKey(m, app, text("r"))
	m = finishList(t, m, app, cmd)
	if view := m.Render(); !strings.Contains(view, "event id:2") || !strings.Contains(view, "selected:1/2") || !strings.Contains(view, "Execute blocked") {
		t.Fatalf("transaction context: %s", view)
	}
	blocked, execute := listKey(m, app, text("x"))
	if execute != nil || !strings.Contains(blocked.Render(), "Execute blocked") {
		t.Fatal("partial preview reached execute without opt-in")
	}
	m, cmd = listKey(m, app, key(tea.KeyCtrlP))
	m = finishList(t, m, app, cmd)
	if view := m.Render(); !strings.Contains(view, "Partial transactions: true") || !strings.Contains(view, "Ready: one target transaction") {
		t.Fatalf("partial choice: %s", view)
	}
	m, _ = listKey(m, app, key(tea.KeyEsc))
	if view := m.Render(); !strings.Contains(view, "Page 2") || !strings.Contains(view, "selected id:2") {
		t.Fatalf("lost page on return: %s", view)
	}
	m, cmd = listKey(m, app, text("p"))
	m = finishList(t, m, app, cmd)
	if view := m.Render(); !strings.Contains(view, "Page 1") || !strings.Contains(view, "selected id:1") {
		t.Fatalf("previous context: %s", view)
	}
}

func TestCancelledListQueryAndLateMessageCannotReplaceNewFilter(t *testing.T) {
	cfg := tuiIndex(t)
	app := tui.NewApp(cfg, "unused")
	m := tui.NewListModel(cfg)
	m.SetSize(320, 100)
	for i := 0; i < 8; i++ {
		m, _ = listKey(m, &app, key(tea.KeyTab))
	}
	m, old := listKey(m, &app, key(tea.KeyEnter))
	late := old()
	m, _ = listKey(m, &app, key(tea.KeyEsc))
	m, _ = listKey(m, &app, key(tea.KeyShiftTab))
	m, _ = listKey(m, &app, key(tea.KeyShiftTab))
	m, _ = listKey(m, &app, key(tea.KeyCtrlU))
	m, _ = listKey(m, &app, text("other"))
	m, _ = listKey(m, &app, key(tea.KeyTab))
	m, _ = listKey(m, &app, key(tea.KeyTab))
	m, current := listKey(m, &app, key(tea.KeyEnter))
	m, _ = m.Update(late, &app)
	if !strings.Contains(m.Render(), "Loading") {
		t.Fatal("old result replaced active filter")
	}
	m = finishList(t, m, &app, current)
	if view := m.Render(); !strings.Contains(view, "No events found") || strings.Contains(view, "selected id:1") {
		t.Fatalf("new filter ignored: %s", view)
	}
}

func TestListTypedKeyFilterAndFullUnchangedColumnDetail(t *testing.T) {
	path, _ := fixtures.KeyIndex(t)
	cfg := &config.Config{SQLite: config.SQLiteConfig{Path: path}, SourceID: "source"}
	app := tui.NewApp(cfg, "unused")
	m := tui.NewListModel(cfg)
	m.SetSize(320, 100)
	for i := 0; i < 7; i++ {
		m, _ = listKey(m, &app, key(tea.KeyTab))
	}
	m, _ = listKey(m, &app, text(`{"part":{"type":"text","value":"A","charset":"utf8mb4"},"code":{"type":"unsigned","value":"18446744073709551615"}}`))
	m, _ = listKey(m, &app, key(tea.KeyTab))
	m, cmd := listKey(m, &app, key(tea.KeyEnter))
	m = finishList(t, m, &app, cmd)
	if view := m.Render(); !strings.Contains(view, "1 event(s)") || !strings.Contains(view, "source.compound") {
		t.Fatalf("composite key filter: %s", view)
	}
	m, cmd = listKey(m, &app, key(tea.KeyEnter))
	m = finishList(t, m, &app, cmd)
	if view := m.Render(); !strings.Contains(view, "* part") || strings.Contains(view, "* note") || !strings.Contains(view, "unchanged 世界") || !strings.Contains(view, "18446744073709551615") {
		t.Fatalf("unchanged/full precision detail: %s", view)
	}
}

func TestPreviousPageKeepsWatermarkUntilExplicitRefresh(t *testing.T) {
	path, original := fixtures.TransactionIndex(t, "COMMIT")
	cfg := &config.Config{SQLite: config.SQLiteConfig{Path: path}, SourceID: "source"}
	m, app := runListPage(t, cfg, "1")
	st, err := store.New(path)
	if err != nil {
		t.Fatal(err)
	}
	e := store.Event{File: "binlog.000000", Pos: 40, EventStartPos: 20, Timestamp: original[0].Timestamp, Action: "UPDATE", SchemaName: "s", TableName: "t", RowEncodingVersion: 1, MetadataStatus: "ordered", BeforeJSON: `{"value":"new"}`, AfterJSON: `{"value":"newer"}`}
	if err := st.CommitFile("source", e.File, []store.Event{e}, false); err != nil {
		t.Fatal(err)
	}
	st.Close()
	m, cmd := listKey(m, app, text("n"))
	m = finishList(t, m, app, cmd)
	m, cmd = listKey(m, app, text("p"))
	m = finishList(t, m, app, cmd)
	if view := m.Render(); !strings.Contains(view, "selected id:1") {
		t.Fatalf("previous page included new insert: %s", view)
	}
	m, cmd = listKey(m, app, key(tea.KeyHome))
	m = finishList(t, m, app, cmd)
	if view := m.Render(); !strings.Contains(view, "selected id:3") {
		t.Fatalf("refresh did not include insert: %s", view)
	}
}

func TestOpenTransactionCannotExecuteFromListPartialPreview(t *testing.T) {
	path, _ := fixtures.TransactionIndex(t, "")
	cfg := &config.Config{SQLite: config.SQLiteConfig{Path: path}, SourceID: "source"}
	m, app := runListPage(t, cfg, "1")
	m, cmd := listKey(m, app, text("r"))
	m = finishList(t, m, app, cmd)
	m, cmd = listKey(m, app, key(tea.KeyCtrlP))
	m = finishList(t, m, app, cmd)
	if view := m.Render(); !strings.Contains(view, "Status: open") || !strings.Contains(view, "Execute blocked") {
		t.Fatalf("open boundary bypassed: %s", view)
	}
	_, cmd = listKey(m, app, text("x"))
	if cmd != nil {
		t.Fatal("open transaction connected to execute")
	}
}
