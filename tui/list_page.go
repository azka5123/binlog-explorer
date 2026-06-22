package tui

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"

	"binlog-explorer/config"
	"binlog-explorer/store"
)

// ── List page ─────────────────────────────────────────────────────────────────

type listPhase int

const (
	listPhaseFilter  listPhase = iota // form
	listPhaseResults                  // viewing results
)

type listFilterField int

const (
	listFieldSchema listFilterField = iota
	listFieldTable
	listFieldAction
	listFieldFrom
	listFieldTo
	listFieldLimit
	listFieldRun
	listFieldBack
	listFieldCount
)

type ListModel struct {
	phase   listPhase
	inputs  []textinput.Model
	focused listFilterField
	vp      viewport.Model
	events  []store.Event
	err     error
	cfg     *config.Config
}

func NewListModel(cfg *config.Config) ListModel {
	defs := []struct {
		placeholder string
		label       string
	}{
		{"(all)", "Schema"},
		{"(all)", "Table"},
		{"INSERT|UPDATE|DELETE", "Action"},
		{"2006-01-02 15:04:05", "From"},
		{"2006-01-02 15:04:05", "To"},
		{"50", "Limit"},
	}

	inputs := make([]textinput.Model, len(defs))
	for i, d := range defs {
		ti := textinput.New()
		ti.Placeholder = d.placeholder
		ti.Width = 30
		if i == 0 {
			ti.Focus()
		}
		// Default limit
		if i == int(listFieldLimit) {
			ti.SetValue("50")
		}
		inputs[i] = ti
	}

	return ListModel{
		inputs:  inputs,
		focused: 0,
		phase:   listPhaseFilter,
		cfg:     cfg,
		vp:      viewport.New(80, 20),
	}
}

// ── Update ────────────────────────────────────────────────────────────────────

func (m ListModel) Update(msg tea.Msg, app *AppModel) (ListModel, tea.Cmd) {
	switch m.phase {
	case listPhaseFilter:
		return m.updateFilter(msg, app)
	case listPhaseResults:
		return m.updateResults(msg, app)
	}
	return m, nil
}

func (m ListModel) updateFilter(msg tea.Msg, app *AppModel) (ListModel, tea.Cmd) {
	if kmsg, ok := msg.(tea.KeyMsg); ok {
		// Esc dan Ctrl+C selalu aktif
		if kmsg.Type == tea.KeyEsc {
			app.page = pageMenu
			return m, nil
		}
		if kmsg.Type == tea.KeyCtrlC {
			return m, tea.Quit
		}

		// Saat focus di tombol (bukan textinput), aktifkan nav keys
		inputFocused := int(m.focused) < len(m.inputs)
		if !inputFocused {
			switch {
			case key.Matches(kmsg, DefaultKeyMap.Up):
				m.focusPrev()
				return m, nil
			case key.Matches(kmsg, DefaultKeyMap.Down), key.Matches(kmsg, DefaultKeyMap.Tab):
				m.focusNext()
				return m, nil
			case key.Matches(kmsg, DefaultKeyMap.Enter):
				if m.focused == listFieldBack {
					app.page = pageMenu
					return m, nil
				}
				if m.focused == listFieldRun {
					return m.doQuery(app)
				}
				return m, nil
			}
		} else {
			// Input sedang focused: Tab pindah field, Enter juga pindah (kecuali di field terakhir)
			switch kmsg.Type {
			case tea.KeyTab:
				m.focusNext()
				return m, nil
			case tea.KeyUp:
				m.focusPrev()
				return m, nil
			case tea.KeyDown:
				m.focusNext()
				return m, nil
			case tea.KeyEnter:
				m.focusNext()
				return m, nil
			}
		}
	}

	// Forward ke input yang aktif
	if int(m.focused) < len(m.inputs) {
		var cmd tea.Cmd
		m.inputs[m.focused], cmd = m.inputs[m.focused].Update(msg)
		return m, cmd
	}
	return m, nil
}

func (m ListModel) updateResults(msg tea.Msg, app *AppModel) (ListModel, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch {
		case key.Matches(msg, DefaultKeyMap.Quit):
			return m, tea.Quit
		case key.Matches(msg, DefaultKeyMap.Back):
			m.phase = listPhaseFilter
			return m, nil
		}
	}
	var cmd tea.Cmd
	m.vp, cmd = m.vp.Update(msg)
	return m, cmd
}

func (m *ListModel) focusNext() {
	if int(m.focused) < len(m.inputs) {
		m.inputs[m.focused].Blur()
	}
	m.focused = (m.focused + 1) % listFieldCount
	if int(m.focused) < len(m.inputs) {
		m.inputs[m.focused].Focus()
	}
}

func (m *ListModel) focusPrev() {
	if int(m.focused) < len(m.inputs) {
		m.inputs[m.focused].Blur()
	}
	if m.focused == 0 {
		m.focused = listFieldCount - 1
	} else {
		m.focused--
	}
	if int(m.focused) < len(m.inputs) {
		m.inputs[m.focused].Focus()
	}
}

func (m ListModel) doQuery(app *AppModel) (ListModel, tea.Cmd) {
	st, err := store.New(m.cfg.SQLite.Path)
	if err != nil {
		m.err = fmt.Errorf("open store: %w", err)
		return m, nil
	}
	defer st.Close()

	f := store.Filter{
		Schema: m.inputs[listFieldSchema].Value(),
		Table:  m.inputs[listFieldTable].Value(),
		Action: strings.ToUpper(m.inputs[listFieldAction].Value()),
	}

	fromStr := m.inputs[listFieldFrom].Value()
	toStr := m.inputs[listFieldTo].Value()
	if fromStr != "" {
		t, err := parseTimeTUI(fromStr)
		if err != nil {
			m.err = fmt.Errorf("invalid From: %w", err)
			return m, nil
		}
		f.From = t
	}
	if toStr != "" {
		t, err := parseTimeTUI(toStr)
		if err != nil {
			m.err = fmt.Errorf("invalid To: %w", err)
			return m, nil
		}
		f.To = t
	}
	limitStr := m.inputs[listFieldLimit].Value()
	limit := 50
	fmt.Sscanf(limitStr, "%d", &limit)
	f.Limit = limit

	events, err := st.QueryEvents(f)
	if err != nil {
		m.err = err
		return m, nil
	}

	m.err = nil
	m.events = events
	m.phase = listPhaseResults

	content := renderEventList(events)
	m.vp.SetContent(content)
	m.vp.GotoTop()
	return m, nil
}

func renderEventList(events []store.Event) string {
	if len(events) == 0 {
		return styleMuted.Render("  No events found.")
	}
	var sb strings.Builder
	for _, e := range events {
		sb.WriteString(fmt.Sprintf("  %s  %s%s%s.%s%s  %s%s%s  id:%d\n",
			badgeAction(e.Action),
			styleValue.Render(e.SchemaName),
			styleMuted.Render("."),
			styleValue.Render(e.TableName),
			"",
			"",
			styleMuted.Render(e.Timestamp.Format("2006-01-02 15:04:05")),
			"", "",
			e.ID,
		))

		switch e.Action {
		case "INSERT":
			sb.WriteString(renderJSONBlock("  after ", e.AfterJSON))
		case "DELETE":
			sb.WriteString(renderJSONBlock("  before", e.BeforeJSON))
		case "UPDATE":
			sb.WriteString(renderDiffBlock(e.BeforeJSON, e.AfterJSON))
		}
		sb.WriteString(styleMuted.Render("  ────────────────────────────────────────────"))
		sb.WriteString("\n\n")
	}
	return sb.String()
}

func renderJSONBlock(label, raw string) string {
	if raw == "" {
		return ""
	}
	m := map[string]interface{}{}
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return "    " + raw + "\n"
	}
	var sb strings.Builder
	for k, v := range m {
		sb.WriteString(fmt.Sprintf("    %-28s %v\n",
			styleMuted.Render(k), formatValTUI(v)))
	}
	return sb.String()
}

func renderDiffBlock(beforeRaw, afterRaw string) string {
	before := map[string]interface{}{}
	after := map[string]interface{}{}
	_ = json.Unmarshal([]byte(beforeRaw), &before)
	_ = json.Unmarshal([]byte(afterRaw), &after)

	var sb strings.Builder
	changed := false
	for k, bv := range before {
		av := after[k]
		if fmt.Sprintf("%v", bv) != fmt.Sprintf("%v", av) {
			changed = true
			sb.WriteString(fmt.Sprintf("    %s\n", styleValue.Render(k)))
			sb.WriteString(fmt.Sprintf("      %s  %v\n", styleDanger.Render("before"), formatValTUI(bv)))
			sb.WriteString(fmt.Sprintf("      %s   %v\n", styleSuccess.Render("after"), formatValTUI(av)))
		}
	}
	if !changed {
		sb.WriteString(styleMuted.Render("    (no changes)") + "\n")
	}
	return sb.String()
}

func formatValTUI(v interface{}) string {
	if v == nil {
		return styleMuted.Render("NULL")
	}
	switch val := v.(type) {
	case string:
		return styleSuccess.Render(fmt.Sprintf("%q", val))
	case float64:
		if val == float64(int64(val)) {
			return styleWarning.Render(fmt.Sprintf("%d", int64(val)))
		}
		return styleWarning.Render(fmt.Sprintf("%v", val))
	default:
		return fmt.Sprintf("%v", val)
	}
}

// ── Size ──────────────────────────────────────────────────────────────────────

func (m *ListModel) SetSize(width, height int) {
	m.vp.Width = width - 2
	if m.vp.Width < 20 {
		m.vp.Width = 20
	}
	m.vp.Height = height - 10
	if m.vp.Height < 5 {
		m.vp.Height = 5
	}
}

// ── View ──────────────────────────────────────────────────────────────────────

func (m ListModel) Render() string {
	var sb strings.Builder
	sb.WriteString(styleTitle.Render("  ☰ List Events  "))
	sb.WriteString("\n\n")

	switch m.phase {
	case listPhaseFilter:
		labels := []string{"Schema", "Table", "Action", "From", "To", "Limit"}
		sb.WriteString(styleMuted.Render("  ── Filters ──────────────────────────────────"))
		sb.WriteString("\n\n")
		for i, label := range labels {
			lbl := styleLabel.Render("  " + label)
			var inp string
			if m.focused == listFilterField(i) {
				inp = styleBoxActive.Render(m.inputs[i].View())
			} else {
				inp = styleBox.Render(m.inputs[i].View())
			}
			sb.WriteString(fmt.Sprintf("%s %s\n", lbl, inp))
		}
		sb.WriteString("\n")

		runBtn := "  [ Run Query ]"
		backBtn := "  [ Back ]"
		if m.focused == listFieldRun {
			runBtn = styleSuccess.Render(runBtn)
		}
		if m.focused == listFieldBack {
			backBtn = styleMuted.Render(backBtn)
		}
		sb.WriteString(runBtn + "   " + backBtn + "\n")

		if m.err != nil {
			sb.WriteString("\n")
			sb.WriteString(styleDanger.Render(fmt.Sprintf("  ✗ %v", m.err)))
			sb.WriteString("\n")
		}
		sb.WriteString("\n")
		sb.WriteString(styleHelp.Render("  tab/↑↓ navigate   enter select   esc back"))

	case listPhaseResults:
		count := fmt.Sprintf("  %d event(s) found", len(m.events))
		sb.WriteString(styleSuccess.Render(count))
		sb.WriteString("\n\n")
		sb.WriteString(m.vp.View())
		sb.WriteString("\n\n")
		sb.WriteString(styleHelp.Render("  ↑↓/PgUp/PgDn scroll   esc back to filters   q quit"))
	}

	return sb.String()
}