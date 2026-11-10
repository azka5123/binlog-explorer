package tui_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"binlog-explorer/config"
	"binlog-explorer/rowdata"
	"binlog-explorer/sqlgen"
	"binlog-explorer/store"
	"binlog-explorer/tui"
	tea "github.com/charmbracelet/bubbletea"
)

func tuiIndex(t *testing.T) *config.Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.db")
	st, err := store.New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	for _, tc := range []struct{ file, before, after string }{{"mysql-bin.000010", "B", "C"}, {"mysql-bin.000002", "A", "B"}} {
		e := store.Event{File: tc.file, Pos: 200, Timestamp: time.Date(2026, 11, 9, 1, 0, 0, 0, time.UTC), Action: "UPDATE", SchemaName: "s", TableName: "t", BeforeJSON: `{"value":"` + tc.before + `"}`, AfterJSON: `{"value":"` + tc.after + `"}`, EventStartPos: 100, RowIndex: 0, RowEncodingVersion: 1, MetadataStatus: "ordered"}
		if err := st.CommitFile("stream", tc.file, []store.Event{e}, false); err != nil {
			t.Fatal(err)
		}
	}
	return &config.Config{SourceID: "stream", SQLite: config.SQLiteConfig{Path: path}, SchemaMapping: map[string]string{}}
}

func key(kind tea.KeyType) tea.KeyMsg { return tea.KeyMsg{Type: kind} }
func text(value string) tea.KeyMsg    { return tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(value)} }

func restoreKeys(m tui.RestoreModel, app *tui.AppModel, messages ...tea.KeyMsg) tui.RestoreModel {
	for _, msg := range messages {
		m, _ = m.Update(msg, app)
	}
	return m
}
func recoverKeys(m tui.RecoverModel, app *tui.AppModel, messages ...tea.KeyMsg) tui.RecoverModel {
	for _, msg := range messages {
		m, _ = m.Update(msg, app)
	}
	return m
}

func TestTUIRestorePreviewKeepsUndoSequenceAndDropsStaleSelection(t *testing.T) {
	cfg := tuiIndex(t)
	app := tui.NewApp(cfg, "unused")
	m := tui.NewRestoreModel(cfg)
	m.SetSize(180, 80)
	// Traverse the seven inputs to the Preview SQL button.
	for i := 0; i < 7; i++ {
		m = restoreKeys(m, &app, key(tea.KeyTab))
	}
	m = restoreKeys(m, &app, key(tea.KeyEnter))
	preview := m.Render()
	undoC := "UPDATE `s`.`t` SET `value` = 'B' WHERE `value` = 'C' LIMIT 1"
	undoB := "UPDATE `s`.`t` SET `value` = 'A' WHERE `value` = 'B' LIMIT 1"
	if strings.Index(preview, undoC) < 0 || strings.Index(preview, undoB) < strings.Index(preview, undoC) {
		t.Fatalf("wrong C → B → A SQL: %s", preview)
	}
	m = restoreKeys(m, &app, key(tea.KeyEsc))
	if view := m.Render(); strings.Contains(view, undoC) || strings.Contains(view, undoB) {
		t.Fatalf("returning to filters retained preview: %s", view)
	}
	// Move from preview to Event ID, enter a new selection, then preview again.
	m = restoreKeys(m, &app, key(tea.KeyUp), key(tea.KeyUp), text("2"), key(tea.KeyTab), key(tea.KeyTab), key(tea.KeyEnter))
	preview = m.Render()
	if strings.Contains(preview, undoC) || !strings.Contains(preview, undoB) || !strings.Contains(preview, "event id:2") {
		t.Fatalf("new event selection ignored: %s", preview)
	}
	m = restoreKeys(m, &app, key(tea.KeyEsc), key(tea.KeyUp), key(tea.KeyCtrlU), text("other"), key(tea.KeyTab), key(tea.KeyEnter))
	if view := m.Render(); strings.Contains(view, undoB) || !strings.Contains(view, "event id 2 not found") {
		t.Fatalf("failed preview retained old SQL: %s", view)
	}
}

func TestTUIRecoverPreviewAndExportShareForwardEntries(t *testing.T) {
	cfg := tuiIndex(t)
	app := tui.NewApp(cfg, "unused")
	m := tui.NewRecoverModel(cfg)
	m.SetSize(180, 80)
	output := filepath.Join(t.TempDir(), "replay.sql")
	m = recoverKeys(m, &app, text("2026-11-08"), key(tea.KeyTab), key(tea.KeyTab), key(tea.KeyTab), text(output), key(tea.KeyTab), key(tea.KeyTab), key(tea.KeyTab), key(tea.KeyEnter))
	preview := m.Render()
	first := "UPDATE `s`.`t` SET `value` = 'B' WHERE `value` = 'A' LIMIT 1"
	second := "UPDATE `s`.`t` SET `value` = 'C' WHERE `value` = 'B' LIMIT 1"
	if strings.Index(preview, first) < 0 || strings.Index(preview, second) < strings.Index(preview, first) {
		t.Fatalf("wrong forward preview: %s", preview)
	}
	m = recoverKeys(m, &app, text("s"))
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatalf("export: %v; view=%s", err, m.Render())
	}
	if strings.Index(string(data), first) < 0 || strings.Index(string(data), second) < strings.Index(string(data), first) {
		t.Fatalf("export order differs from preview: %s", data)
	}
}

func TestSourceFieldsAndScanNavigation(t *testing.T) {
	cfg := tuiIndex(t)
	if m := tui.NewListModel(cfg); !strings.Contains(m.Render(), "stream") {
		t.Fatal("list source flag ignored")
	}
	m := tui.NewScanModel(cfg)
	app := tui.NewApp(cfg, "unused")
	m, _ = m.Update(key(tea.KeyTab), &app)
	m, _ = m.Update(key(tea.KeyCtrlU), &app)
	m, _ = m.Update(text("new-source"), &app)
	m, _ = m.Update(key(tea.KeyShiftTab), &app)
	m, _ = m.Update(key(tea.KeyCtrlU), &app)
	m, _ = m.Update(text("fixture-folder"), &app)
	view := m.Render()
	if !strings.Contains(view, "new-source") || !strings.Contains(view, "fixture-folder") {
		t.Fatalf("Tab/ShiftTab did not reach both scan inputs: %s", view)
	}
}

func TestTUIUsesSharedTypedSQLAndPreciseDisplay(t *testing.T) {
	cfg := tuiIndex(t)
	cfg.SchemaMapping = map[string]string{"s": "mapped`schema"}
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
	// Keep the typed fixture in a fresh index so prefix and ordering checks apply.
	cfg.SQLite.Path = filepath.Join(t.TempDir(), "typed.db")
	st, err := store.New(cfg.SQLite.Path)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.CommitFile("stream", e.File, []store.Event{e, inserted}, false); err != nil {
		st.Close()
		t.Fatal(err)
	}
	st.Close()
	app := tui.NewApp(cfg, "unused")
	restore := tui.NewRestoreModel(cfg)
	restore.SetSize(700, 80)
	for i := 0; i < 7; i++ {
		restore = restoreKeys(restore, &app, key(tea.KeyTab))
	}
	restore = restoreKeys(restore, &app, key(tea.KeyEnter))
	want, err := sqlgen.Restore(e, cfg.SchemaMapping)
	if err != nil || !strings.Contains(restore.Render(), want) {
		t.Fatalf("TUI undo differs from shared SQL: %s %v", restore.Render(), err)
	}
	recover := tui.NewRecoverModel(cfg)
	recover.SetSize(700, 80)
	recover = recoverKeys(recover, &app, text("2026-11-08"))
	for i := 0; i < 6; i++ {
		recover = recoverKeys(recover, &app, key(tea.KeyTab))
	}
	recover = recoverKeys(recover, &app, key(tea.KeyEnter))
	want, err = sqlgen.Recover(e, cfg.SchemaMapping)
	if err != nil || !strings.Contains(recover.Render(), want) {
		t.Fatalf("TUI replay differs from shared SQL: %s %v", recover.Render(), err)
	}
	list := tui.NewListModel(cfg)
	list.SetSize(700, 100)
	for i := 0; i < 8; i++ {
		list, _ = list.Update(key(tea.KeyTab), &app)
	}
	var query tea.Cmd
	list, query = list.Update(key(tea.KeyEnter), &app)
	list, _ = list.Update(query(), &app)
	list, query = list.Update(key(tea.KeyEnter), &app)
	list, _ = list.Update(query(), &app)
	view := list.Render()
	if !strings.Contains(view, "9007199254740992") || !strings.Contains(view, "9007199254740993") || !strings.Contains(view, "binary ff00") || !strings.Contains(view, "世界🙂") {
		t.Fatalf("TUI display lost precision/types: %s", view)
	}
}

func TestTUIScanPublishesPendingCheckpointAndRetriesWithoutDuplicates(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(t.TempDir(), "scan.db")
	if err := os.WriteFile(filepath.Join(dir, "binlog.000001"), []byte{0xfe, 'b', 'i', 'n'}, 0600); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{SourceID: "stream", SQLite: config.SQLiteConfig{Path: path}}
	app := tui.NewApp(cfg, "unused")
	runScan := func() string {
		t.Helper()
		m := tui.NewScanModel(cfg)
		m.SetSize(140, 80)
		m, _ = m.Update(text(dir), &app)
		var cmd tea.Cmd
		m, cmd = m.Update(key(tea.KeyEnter), &app)
		if cmd == nil {
			t.Fatalf("scan did not start: %s", m.Render())
		}
		for cmd != nil {
			// Commands wait for worker messages; bound each wait so a regression
			// reports a test failure instead of hanging the full suite.
			messages := make(chan tea.Msg, 1)
			go func(next tea.Cmd) { messages <- next() }(cmd)
			select {
			case msg := <-messages:
				m, cmd = m.Update(msg, &app)
			case <-time.After(5 * time.Second):
				t.Fatal("TUI scan worker did not finish")
			}
		}
		return m.Render()
	}
	if view := runScan(); !strings.Contains(view, "pending trailing event") || !strings.Contains(view, "Scan complete") {
		t.Fatalf("TUI pending scan: %s", view)
	}
	if view := runScan(); !strings.Contains(view, "unchanged") {
		t.Fatalf("TUI scan retry: %s", view)
	}
	st, err := store.New(path)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	cp, err := st.Checkpoint("stream", "binlog.000001")
	if err != nil || cp.NextPos != 4 || cp.EventCount != 0 {
		t.Fatalf("TUI checkpoint: %+v %v", cp, err)
	}
}

func TestTUIScanFailureSummaryWrapsCauseAndDoesNotRepeatFinalError(t *testing.T) {
	dir := t.TempDir()
	name := "mysql-bin." + strings.Repeat("0", 60) + "1"
	if err := os.WriteFile(filepath.Join(dir, name), []byte("bad!"), 0600); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{SourceID: "stream", SQLite: config.SQLiteConfig{Path: filepath.Join(t.TempDir(), "index.db")}}
	app := tui.NewApp(cfg, "unused")
	m := tui.NewScanModel(cfg)
	m.SetSize(80, 80)
	m, _ = m.Update(text(dir), &app)
	m, cmd := m.Update(key(tea.KeyEnter), &app)
	if cmd == nil {
		t.Fatal("scan did not start")
	}
	for cmd != nil {
		messages := make(chan tea.Msg, 1)
		go func(next tea.Cmd) { messages <- next() }(cmd)
		select {
		case msg := <-messages:
			m, cmd = m.Update(msg, &app)
		case <-time.After(5 * time.Second):
			t.Fatal("scan did not complete")
		}
	}
	view := m.Render()
	if strings.Count(view, "scan failed for 1 file(s)") != 1 {
		t.Fatalf("final error was repeated: %s", view)
	}
	if !strings.Contains(view, "ok: 0, fail: 1") || !strings.Contains(view, "Failure examples") || !strings.Contains(view, "invalid binlog magic header") {
		t.Fatalf("failure totals/cause cropped or missing: %s", view)
	}
}
