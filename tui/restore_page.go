package tui

import (
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	_ "github.com/go-sql-driver/mysql"

	"binlog-explorer/config"
	"binlog-explorer/store"
)

// ── Messages ──────────────────────────────────────────────────────────────────

type restoreProgressMsg string
type restoreDoneMsg struct {
	ok   int
	fail int
	err  error
}

// ── Phase ─────────────────────────────────────────────────────────────────────

type restorePhase int

const (
	restorePhaseFilter  restorePhase = iota
	restorePhasePreview              // dry-run: show SQL
	restorePhaseRunning              // executing
	restorePhaseDone
)

// ── Field indices ─────────────────────────────────────────────────────────────

type restoreField int

const (
	restoreFieldSchema       restoreField = iota // 0
	restoreFieldTable                            // 1
	restoreFieldAction                           // 2
	restoreFieldFrom                             // 3
	restoreFieldTo                               // 4
	restoreFieldEventID                          // 5
	restoreFieldCount_inputs                     // 6
)

const (
	restoreFieldPreview restoreField = iota + restoreFieldCount_inputs // 6
	restoreFieldExecute                                                 // 7
	restoreFieldBack                                                    // 8
	restoreFieldCount                                                   // 9
)

// ── Model ─────────────────────────────────────────────────────────────────────

type RestoreModel struct {
	inputs  []textinput.Model
	focused restoreField
	phase   restorePhase
	vp      viewport.Model
	sqls    []string
	events  []store.Event
	ch      <-chan tea.Msg
	ok      int
	fail    int
	err     error
	cfg     *config.Config
}

func NewRestoreModel(cfg *config.Config) RestoreModel {
	defs := []string{"Schema", "Table", "Action (INSERT|UPDATE|DELETE)", "From", "To", "Event ID (optional)"}
	inputs := make([]textinput.Model, int(restoreFieldCount_inputs))
	for i, label := range defs {
		ti := textinput.New()
		ti.Placeholder = strings.ToLower(label)
		ti.Width = 30
		if i == 0 {
			ti.Focus()
		}
		inputs[i] = ti
	}
	return RestoreModel{
		inputs:  inputs,
		focused: 0,
		phase:   restorePhaseFilter,
		cfg:     cfg,
		vp:      viewport.New(80, 20),
	}
}

// ── Update ────────────────────────────────────────────────────────────────────

func (m RestoreModel) Update(msg tea.Msg, app *AppModel) (RestoreModel, tea.Cmd) {
	switch m.phase {
	case restorePhaseFilter:
		return m.updateFilter(msg, app)
	case restorePhasePreview:
		return m.updatePreview(msg, app)
	case restorePhaseRunning:
		return m.updateRunning(msg, app)
	case restorePhaseDone:
		return m.updateDone(msg, app)
	}
	return m, nil
}

func (m RestoreModel) updateFilter(msg tea.Msg, app *AppModel) (RestoreModel, tea.Cmd) {
	if kmsg, ok := msg.(tea.KeyMsg); ok {
		if kmsg.Type == tea.KeyEsc {
			app.page = pageMenu
			return m, nil
		}
		if kmsg.Type == tea.KeyCtrlC {
			return m, tea.Quit
		}

		inputFocused := int(m.focused) < int(restoreFieldCount_inputs)
		if !inputFocused {
			switch {
			case key.Matches(kmsg, DefaultKeyMap.Up):
				m.restoreFocusPrev()
				return m, nil
			case key.Matches(kmsg, DefaultKeyMap.Down), key.Matches(kmsg, DefaultKeyMap.Tab):
				m.restoreFocusNext()
				return m, nil
			case key.Matches(kmsg, DefaultKeyMap.Enter):
				switch m.focused {
				case restoreFieldBack:
					app.page = pageMenu
					return m, nil
				case restoreFieldPreview:
					return m.doPreview()
				case restoreFieldExecute:
					return m.doExecute()
				}
				return m, nil
			}
		} else {
			switch kmsg.Type {
			case tea.KeyTab:
				m.restoreFocusNext()
				return m, nil
			case tea.KeyUp:
				m.restoreFocusPrev()
				return m, nil
			case tea.KeyDown:
				m.restoreFocusNext()
				return m, nil
			case tea.KeyEnter:
				m.restoreFocusNext()
				return m, nil
			}
		}
	}

	if int(m.focused) < int(restoreFieldCount_inputs) {
		var cmd tea.Cmd
		m.inputs[m.focused], cmd = m.inputs[m.focused].Update(msg)
		return m, cmd
	}
	return m, nil
}

func (m RestoreModel) updatePreview(msg tea.Msg, app *AppModel) (RestoreModel, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch {
		case key.Matches(msg, DefaultKeyMap.Quit):
			return m, tea.Quit
		case key.Matches(msg, DefaultKeyMap.Back):
			m.phase = restorePhaseFilter
			return m, nil
		case msg.String() == "x":
			return m.doExecute()
		}
	}
	var cmd tea.Cmd
	m.vp, cmd = m.vp.Update(msg)
	return m, cmd
}

func (m RestoreModel) updateRunning(msg tea.Msg, app *AppModel) (RestoreModel, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		if key.Matches(msg, DefaultKeyMap.Quit) {
			return m, tea.Quit
		}
	case restoreProgressMsg:
		// append to viewport
		current := m.vp.AtBottom()
		_ = current
		content := m.vp.AtBottom()
		_ = content
		return m, drainRestoreCh(m.ch)
	case restoreDoneMsg:
		m.phase = restorePhaseDone
		m.ok = msg.ok
		m.fail = msg.fail
		m.err = msg.err
		return m, nil
	}
	var cmd tea.Cmd
	m.vp, cmd = m.vp.Update(msg)
	return m, cmd
}

func (m RestoreModel) updateDone(msg tea.Msg, app *AppModel) (RestoreModel, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch {
		case key.Matches(msg, DefaultKeyMap.Quit):
			return m, tea.Quit
		case key.Matches(msg, DefaultKeyMap.Back):
			m.phase = restorePhaseFilter
			return m, nil
		}
	}
	var cmd tea.Cmd
	m.vp, cmd = m.vp.Update(msg)
	return m, cmd
}

func drainRestoreCh(ch <-chan tea.Msg) tea.Cmd {
	return func() tea.Msg { return <-ch }
}

// ── Focus helpers ─────────────────────────────────────────────────────────────

func (m *RestoreModel) restoreFocusNext() {
	if int(m.focused) < int(restoreFieldCount_inputs) {
		m.inputs[m.focused].Blur()
	}
	m.focused = (m.focused + 1) % restoreFieldCount
	if int(m.focused) < int(restoreFieldCount_inputs) {
		m.inputs[m.focused].Focus()
	}
}

func (m *RestoreModel) restoreFocusPrev() {
	if int(m.focused) < int(restoreFieldCount_inputs) {
		m.inputs[m.focused].Blur()
	}
	if m.focused == 0 {
		m.focused = restoreFieldCount - 1
	} else {
		m.focused--
	}
	if int(m.focused) < int(restoreFieldCount_inputs) {
		m.inputs[m.focused].Focus()
	}
}

// ── Query helpers ─────────────────────────────────────────────────────────────

func (m RestoreModel) buildFilter() (store.Filter, error) {
	f := store.Filter{
		Schema: m.inputs[restoreFieldSchema].Value(),
		Table:  m.inputs[restoreFieldTable].Value(),
		Action: strings.ToUpper(m.inputs[restoreFieldAction].Value()),
	}
	if v := m.inputs[restoreFieldFrom].Value(); v != "" {
		t, err := parseTimeTUI(v)
		if err != nil {
			return f, fmt.Errorf("invalid From: %w", err)
		}
		f.From = t
	}
	if v := m.inputs[restoreFieldTo].Value(); v != "" {
		t, err := parseTimeTUI(v)
		if err != nil {
			return f, fmt.Errorf("invalid To: %w", err)
		}
		f.To = t
	}
	return f, nil
}

func (m RestoreModel) fetchEvents() ([]store.Event, error) {
	st, err := store.New(m.cfg.SQLite.Path)
	if err != nil {
		return nil, fmt.Errorf("open store: %w", err)
	}
	defer st.Close()

	// Single event by ID?
	if idStr := m.inputs[restoreFieldEventID].Value(); idStr != "" {
		var id int64
		fmt.Sscanf(idStr, "%d", &id)
		if id > 0 {
			all, err := st.QueryEvents(store.Filter{Limit: 0})
			if err != nil {
				return nil, err
			}
			for _, e := range all {
				if e.ID == id {
					return []store.Event{e}, nil
				}
			}
			return nil, fmt.Errorf("event id %d not found", id)
		}
	}

	f, err := m.buildFilter()
	if err != nil {
		return nil, err
	}
	return st.QueryEvents(f)
}

func (m RestoreModel) doPreview() (RestoreModel, tea.Cmd) {
	events, err := m.fetchEvents()
	if err != nil {
		m.err = err
		return m, nil
	}
	m.err = nil
	m.events = events

	if len(events) == 0 {
		m.err = fmt.Errorf("no events found")
		return m, nil
	}

	sqls := []string{}
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("  %d event(s) — preview SQL\n\n", len(events)))
	for i, e := range events {
		s, err := restoreGenerateSQL(e, m.cfg.SchemaMapping)
		if err != nil {
			sb.WriteString(fmt.Sprintf("  -- [%d] skip event %d: %v\n\n", i+1, e.ID, err))
			continue
		}
		sqls = append(sqls, s)
		sb.WriteString(styleMuted.Render(fmt.Sprintf("  -- [%d] event id:%d  %s  %s.%s\n",
			i+1, e.ID, e.Action, e.SchemaName, e.TableName)))
		sb.WriteString(styleSuccess.Render("  "+s) + ";\n\n")
	}
	m.sqls = sqls
	m.vp.SetContent(sb.String())
	m.vp.GotoTop()
	m.phase = restorePhasePreview
	return m, nil
}

func (m RestoreModel) doExecute() (RestoreModel, tea.Cmd) {
	events := m.events
	sqls := m.sqls
	if len(events) == 0 {
		// no preview yet — fetch first
		var err error
		events, err = m.fetchEvents()
		if err != nil {
			m.err = err
			return m, nil
		}
		sqls = []string{}
		for _, e := range events {
			s, err := restoreGenerateSQL(e, m.cfg.SchemaMapping)
			if err != nil {
				continue
			}
			sqls = append(sqls, s)
		}
		m.events = events
		m.sqls = sqls
	}

	if len(sqls) == 0 {
		m.err = fmt.Errorf("no SQL to execute")
		return m, nil
	}

	ch := make(chan tea.Msg, 128)
	m.ch = ch
	m.phase = restorePhaseRunning
	lines := []string{fmt.Sprintf("  Executing %d statements...\n", len(sqls))}
	m.vp.SetContent(strings.Join(lines, "\n"))
	m.vp.GotoTop()

	go func() {
		db, err := sql.Open("mysql", m.cfg.MySQL.DSN())
		if err != nil {
			ch <- restoreDoneMsg{err: fmt.Errorf("open mysql: %w", err)}
			close(ch)
			return
		}
		defer db.Close()

		ok, fail := 0, 0
		for i, s := range sqls {
			if _, err := db.Exec(s); err != nil {
				ch <- restoreProgressMsg(fmt.Sprintf("  ✗ [%d] %v", i+1, err))
				fail++
			} else {
				ch <- restoreProgressMsg(fmt.Sprintf("  ✓ [%d] OK", i+1))
				ok++
			}
		}
		ch <- restoreDoneMsg{ok: ok, fail: fail}
		close(ch)
	}()

	return m, drainRestoreCh(ch)
}

// ── SQL generators (revert = inverse of the event) ────────────────────────────

func restoreGenerateSQL(e store.Event, mapping map[string]string) (string, error) {
	resolvedSchema := e.SchemaName
	if mapped, ok := mapping[e.SchemaName]; ok && mapped != "" {
		resolvedSchema = mapped
	}
	schema := fmt.Sprintf("`%s`.`%s`", resolvedSchema, e.TableName)
	switch e.Action {
	case "DELETE":
		m := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.BeforeJSON), &m); err != nil {
			return "", err
		}
		return restoreBuildInsert(schema, m), nil
	case "INSERT":
		m := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.AfterJSON), &m); err != nil {
			return "", err
		}
		return restoreBuildDelete(schema, m), nil
	case "UPDATE":
		before := map[string]interface{}{}
		after := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.BeforeJSON), &before); err != nil {
			return "", err
		}
		if err := json.Unmarshal([]byte(e.AfterJSON), &after); err != nil {
			return "", err
		}
		return restoreBuildUpdate(schema, before, after), nil
	default:
		return "", fmt.Errorf("unknown action: %s", e.Action)
	}
}

func restoreBuildInsert(table string, m map[string]interface{}) string {
	cols, vals := []string{}, []string{}
	for k, v := range m {
		cols = append(cols, fmt.Sprintf("`%s`", k))
		vals = append(vals, restoreSQLVal(v))
	}
	return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)", table,
		strings.Join(cols, ", "), strings.Join(vals, ", "))
}

func restoreBuildDelete(table string, m map[string]interface{}) string {
	wheres := []string{}
	for k, v := range m {
		wheres = append(wheres, fmt.Sprintf("`%s` = %s", k, restoreSQLVal(v)))
	}
	return fmt.Sprintf("DELETE FROM %s WHERE %s LIMIT 1", table, strings.Join(wheres, " AND "))
}

func restoreBuildUpdate(table string, before, after map[string]interface{}) string {
	sets, wheres := []string{}, []string{}
	for k, bv := range before {
		sets = append(sets, fmt.Sprintf("`%s` = %s", k, restoreSQLVal(bv)))
		wheres = append(wheres, fmt.Sprintf("`%s` = %s", k, restoreSQLVal(after[k])))
	}
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s LIMIT 1", table,
		strings.Join(sets, ", "), strings.Join(wheres, " AND "))
}

func restoreSQLVal(v interface{}) string {
	if v == nil {
		return "NULL"
	}
	switch val := v.(type) {
	case float64:
		if val == float64(int64(val)) {
			return fmt.Sprintf("%d", int64(val))
		}
		return fmt.Sprintf("%v", val)
	case bool:
		if val {
			return "1"
		}
		return "0"
	default:
		s := fmt.Sprintf("%v", val)
		if isBinaryString(s) {
			// Encode sebagai hex literal supaya MySQL bisa parse binary/encrypted data
			return fmt.Sprintf("x'%s'", hex.EncodeToString([]byte(s)))
		}
		// Escape karakter berbahaya untuk SQL string biasa
		s = strings.ReplaceAll(s, "\\", "\\\\")
		s = strings.ReplaceAll(s, "'", "\\'")
		s = strings.ReplaceAll(s, "\x00", "\\0")
		s = strings.ReplaceAll(s, "\n", "\\n")
		s = strings.ReplaceAll(s, "\r", "\\r")
		s = strings.ReplaceAll(s, "\x1a", "\\Z")
		return fmt.Sprintf("'%s'", s)
	}
}

// isBinaryString returns true jika string mengandung byte non-printable
// (di luar range ASCII printable 0x20-0x7E), kecuali tab dan newline biasa.
func isBinaryString(s string) bool {
	for _, b := range []byte(s) {
		if b < 0x20 && b != 0x09 && b != 0x0A && b != 0x0D {
			return true
		}
		if b > 0x7E {
			return true
		}
	}
	return false
}

// ── Size ──────────────────────────────────────────────────────────────────────

func (m *RestoreModel) SetSize(width, height int) {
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

func (m RestoreModel) Render() string {
	var sb strings.Builder
	sb.WriteString(styleTitle.Render("  ↩ Restore (Undo)  "))
	sb.WriteString("\n\n")

	switch m.phase {
	case restorePhaseFilter:
		m.renderFilterForm(&sb)
	case restorePhasePreview:
		count := fmt.Sprintf("  Preview: %d SQL statement(s)", len(m.sqls))
		sb.WriteString(styleWarning.Render(count))
		sb.WriteString("\n\n")
		sb.WriteString(m.vp.View())
		sb.WriteString("\n\n")
		sb.WriteString(styleHelp.Render("  ↑↓ scroll   x execute   esc back to filters   q quit"))
	case restorePhaseRunning:
		sb.WriteString(styleMuted.Render("  Executing..."))
		sb.WriteString("\n\n")
		sb.WriteString(m.vp.View())
	case restorePhaseDone:
		sb.WriteString(m.vp.View())
		sb.WriteString("\n\n")
		sb.WriteString(styleSuccess.Render(fmt.Sprintf("  ✓ OK: %d", m.ok)))
		if m.fail > 0 {
			sb.WriteString("  ")
			sb.WriteString(styleDanger.Render(fmt.Sprintf("✗ Fail: %d", m.fail)))
		}
		if m.err != nil {
			sb.WriteString("\n")
			sb.WriteString(styleDanger.Render(fmt.Sprintf("  ✗ %v", m.err)))
		}
		sb.WriteString("\n")
		sb.WriteString(styleHelp.Render("  esc back   q quit"))
	}

	return sb.String()
}

func (m RestoreModel) renderFilterForm(sb *strings.Builder) {
	labels := []string{"Schema", "Table", "Action", "From", "To", "Event ID"}

	sb.WriteString(styleMuted.Render("  ── Filters ──────────────────────────────────"))
	sb.WriteString("\n\n")
	for i, label := range labels {
		lbl := styleLabel.Render("  " + label)
		var inp string
		if m.focused == restoreField(i) {
			inp = styleBoxActive.Render(m.inputs[i].View())
		} else {
			inp = styleBox.Render(m.inputs[i].View())
		}
		sb.WriteString(fmt.Sprintf("%s %s\n", lbl, inp))
	}
	sb.WriteString("\n")

	previewBtn := "  [ Preview SQL ]"
	executeBtn := "  [ Execute Now ]"
	backBtn := "  [ Back ]"
	if m.focused == restoreFieldPreview {
		previewBtn = styleWarning.Render(previewBtn)
	}
	if m.focused == restoreFieldExecute {
		executeBtn = styleDanger.Render(executeBtn)
	}
	if m.focused == restoreFieldBack {
		backBtn = styleMuted.Render(backBtn)
	}
	sb.WriteString(previewBtn + "  " + executeBtn + "  " + backBtn + "\n")

	if m.err != nil {
		sb.WriteString("\n")
		sb.WriteString(styleDanger.Render(fmt.Sprintf("  ✗ %v", m.err)))
		sb.WriteString("\n")
	}
	sb.WriteString("\n")
	sb.WriteString(styleHelp.Render("  tab/↑↓ navigate   enter select   esc back   q quit"))
}