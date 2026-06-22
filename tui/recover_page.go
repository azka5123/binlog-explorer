package tui

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	_ "github.com/go-sql-driver/mysql"

	"binlog-explorer/config"
	"binlog-explorer/store"
)

// ── Messages ──────────────────────────────────────────────────────────────────

type recoverProgressMsg string
// skipEntry menyimpan detail event yang diskip untuk ditulis ke log file.
type skipEntry struct {
	eventID int64
	action  string
	schema  string
	table   string
	reason  string // "duplicate" | "no_rows" | custom
	sqlStr  string
}

type recoverDoneMsg struct {
	ok      int
	skip    int
	fail    int
	skipLog []skipEntry
	err     error
}

// ── Phase ─────────────────────────────────────────────────────────────────────

type recoverPhase int

const (
	recoverPhaseFilter  recoverPhase = iota
	recoverPhasePreview              // show summary + SQL count
	recoverPhaseRunning
	recoverPhaseDone
)

// ── Field indices ─────────────────────────────────────────────────────────────

type recoverField int

const (
	recoverFieldFrom         recoverField = iota // 0
	recoverFieldTo                               // 1
	recoverFieldSchema                           // 2
	recoverFieldOutput                           // 3
	recoverFieldCount_inputs                     // 4
)

const (
	recoverFieldExecute  recoverField = iota + recoverFieldCount_inputs // 4
	recoverFieldSaveFile                                                 // 5
	recoverFieldBack                                                     // 6
	recoverFieldCount                                                    // 7
)

// ── Model ─────────────────────────────────────────────────────────────────────

type recoverEntry struct {
	event  store.Event
	sqlStr string
}

type RecoverModel struct {
	inputs  []textinput.Model
	focused recoverField
	phase   recoverPhase
	vp      viewport.Model
	entries  []recoverEntry
	ch       <-chan tea.Msg
	lines    []string
	ok       int
	skip     int
	fail     int
	skipLog  []skipEntry
	skipFile string // path file log yang ditulis
	err      error
	cfg     *config.Config
}

func NewRecoverModel(cfg *config.Config) RecoverModel {
	defs := []struct {
		placeholder string
	}{
		{"2006-01-02 15:04:05  (required)"},
		{"2006-01-02 15:04:05  (optional)"},
		{"(optional, filter schema)"},
		{"recovery.sql  (optional output file)"},
	}
	inputs := make([]textinput.Model, int(recoverFieldCount_inputs))
	for i, d := range defs {
		ti := textinput.New()
		ti.Placeholder = d.placeholder
		ti.Width = 40
		if i == 0 {
			ti.Focus()
		}
		inputs[i] = ti
	}
	return RecoverModel{
		inputs:  inputs,
		focused: 0,
		phase:   recoverPhaseFilter,
		cfg:     cfg,
		vp:      viewport.New(80, 20),
	}
}

// ── Update ────────────────────────────────────────────────────────────────────

func (m RecoverModel) Update(msg tea.Msg, app *AppModel) (RecoverModel, tea.Cmd) {
	switch m.phase {
	case recoverPhaseFilter:
		return m.updateFilter(msg, app)
	case recoverPhasePreview:
		return m.updatePreview(msg, app)
	case recoverPhaseRunning:
		return m.updateRunning(msg, app)
	case recoverPhaseDone:
		return m.updateDone(msg, app)
	}
	return m, nil
}

func (m RecoverModel) updateFilter(msg tea.Msg, app *AppModel) (RecoverModel, tea.Cmd) {
	if kmsg, ok := msg.(tea.KeyMsg); ok {
		if kmsg.Type == tea.KeyEsc {
			app.page = pageMenu
			return m, nil
		}
		if kmsg.Type == tea.KeyCtrlC {
			return m, tea.Quit
		}

		inputFocused := int(m.focused) < int(recoverFieldCount_inputs)
		if !inputFocused {
			switch {
			case key.Matches(kmsg, DefaultKeyMap.Up):
				m.recoverFocusPrev()
				return m, nil
			case key.Matches(kmsg, DefaultKeyMap.Down), key.Matches(kmsg, DefaultKeyMap.Tab):
				m.recoverFocusNext()
				return m, nil
			case key.Matches(kmsg, DefaultKeyMap.Enter):
				switch m.focused {
				case recoverFieldBack:
					app.page = pageMenu
					return m, nil
				case recoverFieldExecute:
					return m.doPreview(true)
				case recoverFieldSaveFile:
					return m.doPreview(false)
				}
				return m, nil
			}
		} else {
			switch kmsg.Type {
			case tea.KeyTab:
				m.recoverFocusNext()
				return m, nil
			case tea.KeyUp:
				m.recoverFocusPrev()
				return m, nil
			case tea.KeyDown:
				m.recoverFocusNext()
				return m, nil
			case tea.KeyEnter:
				m.recoverFocusNext()
				return m, nil
			}
		}
	}
	if int(m.focused) < int(recoverFieldCount_inputs) {
		var cmd tea.Cmd
		m.inputs[m.focused], cmd = m.inputs[m.focused].Update(msg)
		return m, cmd
	}
	return m, nil
}

func (m RecoverModel) updatePreview(msg tea.Msg, app *AppModel) (RecoverModel, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch {
		case key.Matches(msg, DefaultKeyMap.Quit):
			return m, tea.Quit
		case key.Matches(msg, DefaultKeyMap.Back):
			m.phase = recoverPhaseFilter
			return m, nil
		case msg.String() == "x":
			return m.runExecute()
		case msg.String() == "s":
			return m.runSaveFile()
		}
	}
	var cmd tea.Cmd
	m.vp, cmd = m.vp.Update(msg)
	return m, cmd
}

func (m RecoverModel) updateRunning(msg tea.Msg, app *AppModel) (RecoverModel, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		if key.Matches(msg, DefaultKeyMap.Quit) {
			return m, tea.Quit
		}
	case recoverProgressMsg:
		m.lines = append(m.lines, string(msg))
		m.vp.SetContent(strings.Join(m.lines, "\n"))
		m.vp.GotoBottom()
		return m, drainRecoverCh(m.ch)
	case recoverDoneMsg:
		m.phase = recoverPhaseDone
		m.ok = msg.ok
		m.skip = msg.skip
		m.fail = msg.fail
		m.skipLog = msg.skipLog
		m.err = msg.err
		// Tulis skip log ke file jika ada
		if len(msg.skipLog) > 0 {
			m.skipFile = writeSkipLog(msg.skipLog)
		}
		return m, nil
	}
	var cmd tea.Cmd
	m.vp, cmd = m.vp.Update(msg)
	return m, cmd
}

func (m RecoverModel) updateDone(msg tea.Msg, app *AppModel) (RecoverModel, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch {
		case key.Matches(msg, DefaultKeyMap.Quit):
			return m, tea.Quit
		case key.Matches(msg, DefaultKeyMap.Back):
			m.phase = recoverPhaseFilter
			return m, nil
		}
	}
	var cmd tea.Cmd
	m.vp, cmd = m.vp.Update(msg)
	return m, cmd
}

func drainRecoverCh(ch <-chan tea.Msg) tea.Cmd {
	return func() tea.Msg { return <-ch }
}

// ── Focus ─────────────────────────────────────────────────────────────────────

func (m *RecoverModel) recoverFocusNext() {
	if int(m.focused) < int(recoverFieldCount_inputs) {
		m.inputs[m.focused].Blur()
	}
	m.focused = (m.focused + 1) % recoverFieldCount
	if int(m.focused) < int(recoverFieldCount_inputs) {
		m.inputs[m.focused].Focus()
	}
}

func (m *RecoverModel) recoverFocusPrev() {
	if int(m.focused) < int(recoverFieldCount_inputs) {
		m.inputs[m.focused].Blur()
	}
	if m.focused == 0 {
		m.focused = recoverFieldCount - 1
	} else {
		m.focused--
	}
	if int(m.focused) < int(recoverFieldCount_inputs) {
		m.inputs[m.focused].Focus()
	}
}

// ── Core logic ────────────────────────────────────────────────────────────────

func (m RecoverModel) fetchEntries() ([]recoverEntry, error) {
	fromStr := m.inputs[recoverFieldFrom].Value()
	if strings.TrimSpace(fromStr) == "" {
		return nil, fmt.Errorf("From time is required")
	}
	from, err := parseTimeTUI(fromStr)
	if err != nil {
		return nil, fmt.Errorf("invalid From: %w", err)
	}

	var to time.Time
	if v := m.inputs[recoverFieldTo].Value(); v != "" {
		to, err = parseTimeTUI(v)
		if err != nil {
			return nil, fmt.Errorf("invalid To: %w", err)
		}
	}

	st, err := store.New(m.cfg.SQLite.Path)
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}
	defer st.Close()

	f := store.Filter{
		Schema: m.inputs[recoverFieldSchema].Value(),
		From:   from,
		To:     to,
		Limit:  0,
	}
	events, err := st.QueryEvents(f)
	if err != nil {
		return nil, err
	}

	entries := make([]recoverEntry, 0, len(events))
	for _, e := range events {
		s, err := recoverGenerateSQL(e, m.cfg.SchemaMapping)
		if err != nil {
			continue
		}
		entries = append(entries, recoverEntry{event: e, sqlStr: s})
	}
	return entries, nil
}

func (m RecoverModel) doPreview(executeMode bool) (RecoverModel, tea.Cmd) {
	entries, err := m.fetchEntries()
	if err != nil {
		m.err = err
		return m, nil
	}
	if len(entries) == 0 {
		m.err = fmt.Errorf("no events found")
		return m, nil
	}
	m.err = nil
	m.entries = entries

	// Build preview content
	tableCount := map[string]map[string]int{}
	for _, en := range entries {
		e := en.event
		key := e.SchemaName + "." + e.TableName
		if tableCount[key] == nil {
			tableCount[key] = map[string]int{}
		}
		tableCount[key][e.Action]++
	}

	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("  %d SQL statement(s) ready\n\n", len(entries)))
	sb.WriteString("  Tables affected:\n")
	for tbl, actions := range tableCount {
		sb.WriteString(fmt.Sprintf("    %-40s  INSERT:%-5d UPDATE:%-5d DELETE:%-5d\n",
			tbl, actions["INSERT"], actions["UPDATE"], actions["DELETE"]))
	}
	sb.WriteString("\n")
	if executeMode {
		sb.WriteString(styleWarning.Render("  Press x to execute directly to DB") + "\n")
	}
	outPath := strings.TrimSpace(m.inputs[recoverFieldOutput].Value())
	if outPath != "" {
		sb.WriteString(styleMuted.Render(fmt.Sprintf("  Output file: %s", outPath)) + "\n")
		sb.WriteString(styleSuccess.Render("  Press s to save SQL file") + "\n")
	} else {
		sb.WriteString(styleMuted.Render("  Set Output field to save as SQL file") + "\n")
	}

	m.vp.SetContent(sb.String())
	m.vp.GotoTop()
	m.phase = recoverPhasePreview
	return m, nil
}

func (m RecoverModel) runExecute() (RecoverModel, tea.Cmd) {
	if len(m.entries) == 0 {
		m.err = fmt.Errorf("no entries — run preview first")
		return m, nil
	}

	ch := make(chan tea.Msg, 256)
	m.ch = ch
	m.lines = []string{}
	m.phase = recoverPhaseRunning
	entries := m.entries
	cfg := m.cfg

	go func() {
		db, err := sql.Open("mysql", cfg.MySQL.DSN())
		if err != nil {
			ch <- recoverDoneMsg{err: fmt.Errorf("open mysql: %w", err)}
			close(ch)
			return
		}
		defer db.Close()

		// Setup session supaya kompatibel dengan engine berbeda
		sessionStmts := []string{
			"SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci",
			"SET foreign_key_checks = 0",
			"SET sql_mode = ''",
			"SET time_zone = '+00:00'",
		}
		for _, stmt := range sessionStmts {
			if _, serr := db.Exec(stmt); serr != nil {
				ch <- recoverProgressMsg(fmt.Sprintf("  ⚠ session: %s → %v", stmt, serr))
			}
		}
		defer db.Exec("SET foreign_key_checks = 1")

		// Log schema mapping yang aktif
		ch <- recoverProgressMsg(fmt.Sprintf("  ℹ Schema mapping:"))
		if len(cfg.SchemaMapping) == 0 {
			ch <- recoverProgressMsg("    (none) — schema dari binlog dipakai as-is")
		}
		for from, to := range cfg.SchemaMapping {
			ch <- recoverProgressMsg(fmt.Sprintf("    %s → %s", from, to))
		}
		ch <- recoverProgressMsg("")

		ok, skip, fail := 0, 0, 0
		total := len(entries)
		var skipLog []skipEntry

		for i, en := range entries {
			res, execErr := db.Exec(en.sqlStr)
			if execErr != nil {
				if isDuplicateErr(execErr) {
					skip++
					skipLog = append(skipLog, skipEntry{
						eventID: en.event.ID,
						action:  en.event.Action,
						schema:  en.event.SchemaName,
						table:   en.event.TableName,
						reason:  "duplicate",
						sqlStr:  en.sqlStr,
					})
				} else {
					ch <- recoverProgressMsg(fmt.Sprintf(
						"  ✗ event %d [%s]: %v", en.event.ID, en.event.Action, execErr))
					fail++
				}
			} else {
				rows, _ := res.RowsAffected()
				if rows == 0 {
					skip++
					skipLog = append(skipLog, skipEntry{
						eventID: en.event.ID,
						action:  en.event.Action,
						schema:  en.event.SchemaName,
						table:   en.event.TableName,
						reason:  "no_rows_affected",
						sqlStr:  en.sqlStr,
					})
				} else {
					ok++
				}
			}
			if (i+1)%200 == 0 || i+1 == total {
				pct := float64(i+1) / float64(total) * 100
				ch <- recoverProgressMsg(fmt.Sprintf(
					"  Progress: %d/%d (%.0f%%)  ok:%d skip:%d fail:%d",
					i+1, total, pct, ok, skip, fail))
			}
		}

		ch <- recoverDoneMsg{ok: ok, skip: skip, fail: fail, skipLog: skipLog}
		close(ch)
	}()

	return m, drainRecoverCh(ch)
}

func (m RecoverModel) runSaveFile() (RecoverModel, tea.Cmd) {
	outPath := strings.TrimSpace(m.inputs[recoverFieldOutput].Value())
	if outPath == "" {
		outPath = "recovery.sql"
	}
	if len(m.entries) == 0 {
		m.err = fmt.Errorf("no entries — run preview first")
		return m, nil
	}

	f, err := os.Create(outPath)
	if err != nil {
		m.err = fmt.Errorf("create file: %w", err)
		return m, nil
	}
	defer f.Close()

	from := m.inputs[recoverFieldFrom].Value()
	fmt.Fprintf(f, "-- Recovery SQL\n")
	fmt.Fprintf(f, "-- Generated : %s\n", time.Now().Format("2006-01-02 15:04:05"))
	fmt.Fprintf(f, "-- From      : %s\n", from)
	fmt.Fprintf(f, "-- Events    : %d\n\n", len(m.entries))
	fmt.Fprintf(f, "SET FOREIGN_KEY_CHECKS=0;\n\n")
	for _, en := range m.entries {
		e := en.event
		fmt.Fprintf(f, "-- [%s] %s | event:%d\n",
			e.Action, e.Timestamp.Format("2006-01-02 15:04:05"), e.ID)
		fmt.Fprintf(f, "%s;\n\n", en.sqlStr)
	}
	fmt.Fprintf(f, "SET FOREIGN_KEY_CHECKS=1;\n")

	m.phase = recoverPhaseDone
	m.ok = len(m.entries)
	m.err = nil
	// put a done message in lines
	m.lines = []string{
		fmt.Sprintf("  ✓ Saved %d statements to: %s", len(m.entries), outPath),
		fmt.Sprintf("  Run with: mysql -u root -p dbname < %s", outPath),
	}
	m.vp.SetContent(strings.Join(m.lines, "\n"))
	return m, nil
}


// writeSkipLog menulis detail skipped events ke file log.
// Return path file yang ditulis, atau string kosong jika gagal.
func writeSkipLog(entries []skipEntry) string {
	path := fmt.Sprintf("recover_skip_%s.log", time.Now().Format("20060102_150405"))
	f, err := os.Create(path)
	if err != nil {
		return ""
	}
	defer f.Close()

	fmt.Fprintf(f, "# Recover Skip Log\n")
	fmt.Fprintf(f, "# Generated: %s\n", time.Now().Format("2006-01-02 15:04:05"))
	fmt.Fprintf(f, "# Total skipped: %d\n\n", len(entries))

	// Group by reason
	byReason := map[string][]skipEntry{}
	for _, e := range entries {
		byReason[e.reason] = append(byReason[e.reason], e)
	}

	for reason, group := range byReason {
		fmt.Fprintf(f, "## %s (%d entries)\n", reason, len(group))
		fmt.Fprintf(f, "%-10s %-8s %-30s %s\n", "event_id", "action", "table", "reason")
		fmt.Fprintf(f, "%s\n", strings.Repeat("-", 70))
		for _, e := range group {
			fmt.Fprintf(f, "%-10d %-8s %-30s %s\n",
				e.eventID, e.action,
				e.schema+"."+e.table,
				e.reason,
			)
		}
		fmt.Fprintln(f)
	}

	// SQL section — tiap skip entry dengan SQL-nya
	fmt.Fprintf(f, "## SQL Statements (dapat di-run manual)\n\n")
	for _, e := range entries {
		fmt.Fprintf(f, "-- event:%d  [%s]  %s.%s  reason:%s\n",
			e.eventID, e.action, e.schema, e.table, e.reason)
		fmt.Fprintf(f, "%s;\n\n", e.sqlStr)
	}

	return path
}

// isDuplicateErr returns true untuk error duplicate key (1062) dari MySQL.
func isDuplicateErr(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "1062") || strings.Contains(s, "Duplicate entry")
}

// ── SQL generation (forward replay) ──────────────────────────────────────────

func recoverGenerateSQL(e store.Event, mapping map[string]string) (string, error) {
	resolved := mapping[e.SchemaName]
	if resolved == "" {
		resolved = e.SchemaName
	}
	schema := fmt.Sprintf("`%s`.`%s`", resolved, e.TableName)

	switch e.Action {
	case "INSERT":
		m := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.AfterJSON), &m); err != nil {
			return "", err
		}
		return recoverBuildInsertIgnore(schema, m), nil
	case "UPDATE":
		before := map[string]interface{}{}
		after := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.BeforeJSON), &before); err != nil {
			return "", err
		}
		if err := json.Unmarshal([]byte(e.AfterJSON), &after); err != nil {
			return "", err
		}
		return recoverBuildUpdate(schema, after, before), nil
	case "DELETE":
		m := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.BeforeJSON), &m); err != nil {
			return "", err
		}
		return recoverBuildDelete(schema, m), nil
	default:
		return "", fmt.Errorf("unknown action: %s", e.Action)
	}
}

func recoverBuildInsertIgnore(table string, m map[string]interface{}) string {
	cols, vals := []string{}, []string{}
	for k, v := range m {
		cols = append(cols, fmt.Sprintf("`%s`", k))
		vals = append(vals, restoreSQLVal(v)) // reuse same val formatter
	}
	return fmt.Sprintf("INSERT IGNORE INTO %s (%s) VALUES (%s)", table,
		strings.Join(cols, ", "), strings.Join(vals, ", "))
}

func recoverBuildUpdate(table string, after, before map[string]interface{}) string {
	sets, wheres := []string{}, []string{}
	for k, av := range after {
		sets = append(sets, fmt.Sprintf("`%s` = %s", k, restoreSQLVal(av)))
	}
	for k, bv := range before {
		wheres = append(wheres, fmt.Sprintf("`%s` = %s", k, restoreSQLVal(bv)))
	}
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s LIMIT 1", table,
		strings.Join(sets, ", "), strings.Join(wheres, " AND "))
}

func recoverBuildDelete(table string, m map[string]interface{}) string {
	wheres := []string{}
	for k, v := range m {
		wheres = append(wheres, fmt.Sprintf("`%s` = %s", k, restoreSQLVal(v)))
	}
	return fmt.Sprintf("DELETE FROM %s WHERE %s LIMIT 1", table, strings.Join(wheres, " AND "))
}

// ── Size ──────────────────────────────────────────────────────────────────────

func (m *RecoverModel) SetSize(width, height int) {
	m.vp.Width = width - 2
	if m.vp.Width < 20 {
		m.vp.Width = 20
	}
	m.vp.Height = height - 14
	if m.vp.Height < 5 {
		m.vp.Height = 5
	}
}

// ── View ──────────────────────────────────────────────────────────────────────

func (m RecoverModel) Render() string {
	var sb strings.Builder
	sb.WriteString(styleTitle.Render("  ▶ Recover (Replay)  "))
	sb.WriteString("\n\n")

	switch m.phase {
	case recoverPhaseFilter:
		m.renderForm(&sb)
	case recoverPhasePreview:
		sb.WriteString(styleWarning.Render("  Preview"))
		sb.WriteString("\n\n")
		sb.WriteString(m.vp.View())
		sb.WriteString("\n\n")
		sb.WriteString(styleHelp.Render("  x execute to DB   s save SQL file   esc back   q quit"))
	case recoverPhaseRunning:
		sb.WriteString(styleMuted.Render("  Executing..."))
		sb.WriteString("\n\n")
		sb.WriteString(m.vp.View())
	case recoverPhaseDone:
		sb.WriteString(m.vp.View())
		sb.WriteString("\n\n")
		if m.err != nil {
			sb.WriteString(styleDanger.Render(fmt.Sprintf("  ✗ %v", m.err)))
		} else {
			sb.WriteString(styleSuccess.Render(fmt.Sprintf("  ✓ OK: %d", m.ok)))
			if m.fail > 0 {
				sb.WriteString("  ")
				sb.WriteString(styleDanger.Render(fmt.Sprintf("✗ Fail: %d", m.fail)))
			}
		}
		sb.WriteString("\n")
		sb.WriteString(styleHelp.Render("  esc back   q quit"))
	}

	return sb.String()
}

func (m RecoverModel) renderForm(sb *strings.Builder) {
	labels := []string{"From *", "To", "Schema", "Output File"}

	sb.WriteString(styleMuted.Render("  ── Time Range & Options ─────────────────────"))
	sb.WriteString("\n\n")
	for i, label := range labels {
		lbl := styleLabel.Render("  " + label)
		var inp string
		if m.focused == recoverField(i) {
			inp = styleBoxActive.Render(m.inputs[i].View())
		} else {
			inp = styleBox.Render(m.inputs[i].View())
		}
		sb.WriteString(fmt.Sprintf("%s %s\n", lbl, inp))
	}
	sb.WriteString("\n")

	executeBtn := "  [ Execute to DB ]"
	saveBtn := "  [ Save SQL File ]"
	backBtn := "  [ Back ]"
	if m.focused == recoverFieldExecute {
		executeBtn = styleDanger.Render(executeBtn)
	}
	if m.focused == recoverFieldSaveFile {
		saveBtn = styleWarning.Render(saveBtn)
	}
	if m.focused == recoverFieldBack {
		backBtn = styleMuted.Render(backBtn)
	}
	sb.WriteString(executeBtn + "  " + saveBtn + "  " + backBtn + "\n")

	if m.err != nil {
		sb.WriteString("\n")
		sb.WriteString(styleDanger.Render(fmt.Sprintf("  ✗ %v", m.err)))
		sb.WriteString("\n")
	}
	sb.WriteString("\n")
	sb.WriteString(styleHelp.Render("  tab/↑↓ navigate   enter select   esc back   q quit"))
}