package tui

import (
	"context"
	"fmt"
	"strings"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	_ "github.com/go-sql-driver/mysql"

	"binlog-explorer/config"
	"binlog-explorer/executor"
	"binlog-explorer/operations"
	"binlog-explorer/sqlgen"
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
	restoreFieldSchema  restoreField = iota // 0
	restoreFieldTable                       // 1
	restoreFieldAction                      // 2
	restoreFieldFrom                        // 3
	restoreFieldTo                          // 4
	restoreFieldEventID                     // 5
	restoreFieldSource
	restoreFieldCount_inputs // 6
)

const (
	restoreFieldPreview restoreField = iota + restoreFieldCount_inputs // 6
	restoreFieldExecute                                                // 7
	restoreFieldBack                                                   // 8
	restoreFieldCount                                                  // 9
)

// ── Model ─────────────────────────────────────────────────────────────────────

type RestoreModel struct {
	returnToList    bool
	allowPartial    bool
	continueOnError bool
	cancel          context.CancelFunc

	inputs  []textinput.Model
	focused restoreField
	phase   restorePhase
	vp      viewport.Model
	lines   []string
	entries []store.Statement
	events  []store.Event
	ch      <-chan tea.Msg
	ok      int
	fail    int
	err     error
	cfg     *config.Config
}

func NewRestoreModel(cfg *config.Config) RestoreModel {
	defs := []string{"Schema", "Table", "Action (INSERT|UPDATE|DELETE)", "From", "To", "Event ID (optional)", "Source ID (all if empty)"}
	inputs := make([]textinput.Model, int(restoreFieldCount_inputs))
	for i, label := range defs {
		ti := textinput.New()
		ti.Placeholder = strings.ToLower(label)
		ti.Width = 30
		if i == int(restoreFieldSource) {
			ti.SetValue(cfg.SourceID)
		}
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
	if keyMsg, ok := msg.(tea.KeyMsg); ok && (m.phase == restorePhaseFilter || m.phase == restorePhasePreview) {
		if keyMsg.Type == tea.KeyCtrlP {
			m.allowPartial = !m.allowPartial
			m.entries = nil
			m.phase = restorePhaseFilter
			return m, nil
		}
		if keyMsg.Type == tea.KeyCtrlN {
			m.continueOnError = !m.continueOnError
			return m, nil
		}
	}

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
			if m.returnToList {
				app.page = pageList
				return m, nil
			}
			m.phase = restorePhaseFilter
			m.events = nil
			m.entries = nil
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
			if m.cancel != nil {
				m.cancel()
			}
			return m, nil
		}
	case restoreProgressMsg:
		m.lines = append(m.lines, string(msg))
		m.vp.SetContent(strings.Join(m.lines, "\n"))
		m.vp.GotoBottom()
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
			if m.returnToList {
				app.page = pageList
				return m, nil
			}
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
		SourceID: strings.TrimSpace(m.inputs[restoreFieldSource].Value()),
		Schema:   m.inputs[restoreFieldSchema].Value(),
		Table:    m.inputs[restoreFieldTable].Value(),
		Action:   strings.ToUpper(m.inputs[restoreFieldAction].Value()),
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
			selected, err := st.QueryOperationEvents(store.Filter{EventID: id, SourceID: strings.TrimSpace(m.inputs[restoreFieldSource].Value())}, true)
			if err != nil {
				return nil, err
			}
			if len(selected) > 0 {
				return selected, nil
			}
			return nil, fmt.Errorf("event id %d not found", id)
		}
	}

	f, err := m.buildFilter()
	if err != nil {
		return nil, err
	}
	return st.QueryOperationEvents(f, true)
}

func (m RestoreModel) doPreview() (RestoreModel, tea.Cmd) {
	m.events = nil
	m.entries = nil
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

	if trackedSelection(len(events), func(i int) store.Event { return events[i] }) {
		opts := executor.Options{Reverse: true, Mapping: m.cfg.SchemaMapping, AllowPartialTransactions: m.allowPartial}
		groups, err := prepareOperation(m.cfg.SQLite.Path, len(events), func(i int) store.Event { return events[i] }, opts)
		if err != nil {
			m.err = err
			return m, nil
		}
		var sb strings.Builder
		if err := operations.WriteSQL(&sb, groups, opts); err != nil {
			m.err = err
			return m, nil
		}
		for _, e := range events {
			statement, _ := operations.SQL(e, opts)
			m.entries = append(m.entries, store.Statement{Event: e, SQL: statement})
		}
		m.vp.SetContent(sb.String())
		m.vp.GotoTop()
		m.phase = restorePhasePreview
		return m, nil
	}
	entries := []store.Statement{}
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("  %d event(s) — preview SQL\n\n", len(events)))
	for i, e := range events {
		s, err := restoreGenerateSQL(e, m.cfg.SchemaMapping)
		if err != nil {
			sb.WriteString(fmt.Sprintf("  -- [%d] skip event %d: %v\n\n", i+1, e.ID, err))
			continue
		}
		entries = append(entries, store.Statement{Event: e, SQL: s})
		sb.WriteString(styleMuted.Render(fmt.Sprintf("  -- [%d] event id:%d  %s  %s.%s\n",
			i+1, e.ID, e.Action, e.SchemaName, e.TableName)))
		sb.WriteString(styleSuccess.Render("  "+s) + ";\n\n")
	}
	m.entries = entries
	m.vp.SetContent(sb.String())
	m.vp.GotoTop()
	m.phase = restorePhasePreview
	return m, nil
}

func (m RestoreModel) doExecute() (RestoreModel, tea.Cmd) {
	if m.phase != restorePhasePreview {
		return m.doPreview()
	}
	events := m.events
	if len(events) == 0 {
		m.err = fmt.Errorf("no events to execute")
		return m, nil
	}
	opts := executor.Options{Reverse: true, Mapping: m.cfg.SchemaMapping, AllowPartialTransactions: m.allowPartial, ContinueOnError: m.continueOnError}
	if _, err := prepareOperation(m.cfg.SQLite.Path, len(events), func(i int) store.Event { return events[i] }, opts); err != nil {
		m.err = err
		return m, nil
	}
	ch := make(chan tea.Msg, 128)
	m.ch = ch
	m.phase = restorePhaseRunning
	m.lines = []string{"  Executing source transactions; q/ctrl+c cancels and waits for cleanup."}
	m.vp.SetContent(strings.Join(m.lines, "\n"))
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	cfg := *m.cfg
	go func() {
		defer close(ch)
		defer cancel()
		report, err := executeOperation(ctx, cfg, len(events), func(i int) store.Event { return events[i] }, opts, func(line string) { ch <- restoreProgressMsg(line) })
		ch <- restoreDoneMsg{ok: report.Applied, fail: report.RolledBack + report.Unknown, err: err}
	}()
	return m, drainRestoreCh(ch)
}

// ── SQL generators (revert = inverse of the event) ────────────────────────────

func restoreGenerateSQL(e store.Event, mapping map[string]string) (string, error) {
	return sqlgen.Restore(e, mapping)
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
	if m.phase == restorePhaseFilter || m.phase == restorePhasePreview {
		sb.WriteString(fmt.Sprintf("  Partial transactions: %t (ctrl+p)   Continue after rollback: %t (ctrl+n)\n\n", m.allowPartial, m.continueOnError))
	}

	switch m.phase {
	case restorePhaseFilter:
		m.renderFilterForm(&sb)
	case restorePhasePreview:
		count := fmt.Sprintf("  Preview: %d SQL statement(s)", len(m.entries))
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
	labels := []string{"Schema", "Table", "Action", "From", "To", "Event ID", "Source ID"}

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
