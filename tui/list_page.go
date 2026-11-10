package tui

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"

	"binlog-explorer/config"
	"binlog-explorer/executor"
	"binlog-explorer/metadata"
	"binlog-explorer/operations"
	"binlog-explorer/rowdata"
	"binlog-explorer/store"
	"binlog-explorer/transactions"
)

type listPhase int

const (
	listPhaseFilter listPhase = iota
	listPhaseResults
	listPhaseLoading
	listPhaseDetail
	listPhasePreview
)

type listFilterField int

const (
	listFieldSchema listFilterField = iota
	listFieldTable
	listFieldAction
	listFieldFrom
	listFieldTo
	listFieldLimit
	listFieldSource
	listFieldKey
	listFieldRun
	listFieldBack
	listFieldCount
)

type pageBookmark struct {
	Cursor           string
	Number, Selected int
}
type listLoadedMsg struct {
	request    uint64
	kind       string
	page       store.EventPage
	bookmark   pageBookmark
	history    []pageBookmark
	event      store.Event
	content    string
	rawContent string
	ready      bool
	blocked    error
	err        error
}

var nextListRequest atomic.Uint64

type ListModel struct {
	phase, returnPhase                          listPhase
	inputs                                      []textinput.Model
	focused                                     listFilterField
	vp                                          viewport.Model
	events                                      []store.Event
	selected                                    int
	detail                                      *store.Event
	filter                                      store.Filter
	pageSize                                    int
	cursor, nextCursor                          string
	pageNumber                                  int
	history                                     []pageBookmark
	request                                     uint64
	cancel                                      context.CancelFunc
	allowPartial, continueOnError, previewReady bool
	blocked                                     error
	displayRaw                                  string
	err                                         error
	cfg                                         *config.Config
}

func NewListModel(cfg *config.Config) ListModel {
	placeholders := []string{"(all)", "(all)", "INSERT|UPDATE|DELETE", "2006-01-02 15:04:05", "2006-01-02 15:04:05", "50", "(all)", "single PK value or typed key JSON"}
	inputs := make([]textinput.Model, len(placeholders))
	for i, p := range placeholders {
		ti := textinput.New()
		ti.Prompt = ""
		ti.Placeholder = p
		ti.Width = 40
		ti.CharLimit = store.MaxKeyFilterBytes
		if i == int(listFieldSource) {
			ti.SetValue(cfg.SourceID)
		}
		if i == int(listFieldLimit) {
			ti.SetValue("50")
		}
		if i == 0 {
			ti.Focus()
		}
		inputs[i] = ti
	}
	return ListModel{inputs: inputs, cfg: cfg, vp: viewport.New(80, 20), pageSize: 50, pageNumber: 1}
}

func (m ListModel) Update(msg tea.Msg, app *AppModel) (ListModel, tea.Cmd) {
	if loaded, ok := msg.(listLoadedMsg); ok {
		if loaded.request != m.request || m.phase != listPhaseLoading {
			return m, nil
		}
		if m.cancel != nil {
			m.cancel()
			m.cancel = nil
		}
		if loaded.err != nil {
			m.phase = m.returnPhase
			m.err = loaded.err
			return m, nil
		}
		m.err = nil
		switch loaded.kind {
		case "page":
			m.events = loaded.page.Events
			m.cursor = loaded.page.Cursor
			m.nextCursor = loaded.page.NextCursor
			m.pageNumber = loaded.bookmark.Number
			m.selected = loaded.bookmark.Selected
			m.history = loaded.history
			if m.selected >= len(m.events) {
				m.selected = len(m.events) - 1
			}
			if m.selected < 0 {
				m.selected = 0
			}
			m.detail = nil
			m.previewReady = false
			m.phase = listPhaseResults
			m.refreshResults()
		case "detail":
			m.detail = &loaded.event
			m.displayRaw = loaded.rawContent
			m.phase = listPhaseDetail
			m.vp.SetContent(loaded.content)
			m.vp.GotoTop()
		case "preview":
			m.detail = &loaded.event
			m.previewReady = loaded.ready
			m.blocked = loaded.blocked
			m.displayRaw = loaded.rawContent
			m.phase = listPhasePreview
			m.vp.SetContent(loaded.content)
			m.vp.GotoTop()
		}
		return m, nil
	}
	if k, ok := msg.(tea.KeyMsg); ok && m.phase == listPhaseLoading {
		if k.Type == tea.KeyEsc || key.Matches(k, DefaultKeyMap.Quit) {
			if m.cancel != nil {
				m.cancel()
				m.cancel = nil
			}
			m.request = nextListRequest.Add(1)
			m.phase = m.returnPhase
			if key.Matches(k, DefaultKeyMap.Quit) {
				return m, tea.Quit
			}
			return m, nil
		}
		return m, nil
	}
	if m.phase == listPhaseFilter {
		return m.updateFilter(msg, app)
	}
	if k, ok := msg.(tea.KeyMsg); ok {
		if key.Matches(k, DefaultKeyMap.Quit) {
			return m, tea.Quit
		}
		if key.Matches(k, DefaultKeyMap.Back) {
			if m.phase == listPhaseResults {
				m.phase = listPhaseFilter
			} else {
				m.phase = listPhaseResults
				m.refreshResults()
			}
			m.err = nil
			return m, nil
		}
		switch m.phase {
		case listPhaseResults:
			if k.Type == tea.KeyPgDown || k.Type == tea.KeyPgUp || k.Type == tea.KeyEnd {
				step := m.vp.Height / 2
				if step < 1 {
					step = 1
				}
				if k.Type == tea.KeyPgDown {
					m.selected += step
				} else if k.Type == tea.KeyPgUp {
					m.selected -= step
				} else {
					m.selected = len(m.events) - 1
				}
				if m.selected >= len(m.events) {
					m.selected = len(m.events) - 1
				}
				if m.selected < 0 {
					m.selected = 0
				}
				m.refreshResults()
				return m, nil
			}
			switch {
			case key.Matches(k, DefaultKeyMap.Up):
				if m.selected > 0 {
					m.selected--
					m.refreshResults()
				}
				return m, nil
			case key.Matches(k, DefaultKeyMap.Down):
				if m.selected+1 < len(m.events) {
					m.selected++
					m.refreshResults()
				}
				return m, nil
			case key.Matches(k, DefaultKeyMap.NextPage):
				if m.nextCursor != "" {
					history := append(append([]pageBookmark(nil), m.history...), pageBookmark{m.cursor, m.pageNumber, m.selected})
					if len(history) > 128 {
						history = history[len(history)-128:]
					}
					return m.loadPage(pageBookmark{Cursor: m.nextCursor, Number: m.pageNumber + 1}, history)
				}
				return m, nil
			case key.Matches(k, DefaultKeyMap.PreviousPage):
				if len(m.history) > 0 {
					last := m.history[len(m.history)-1]
					return m.loadPage(last, append([]pageBookmark(nil), m.history[:len(m.history)-1]...))
				}
				return m, nil
			case key.Matches(k, DefaultKeyMap.Refresh):
				return m.loadPage(pageBookmark{Number: 1}, nil)
			case key.Matches(k, DefaultKeyMap.Enter):
				return m.loadSelected(false)
			case key.Matches(k, DefaultKeyMap.Restore):
				return m.loadSelected(true)
			}
		case listPhaseDetail:
			if key.Matches(k, DefaultKeyMap.Restore) {
				return m.loadSelected(true)
			}
		case listPhasePreview:
			if k.Type == tea.KeyCtrlP {
				m.allowPartial = !m.allowPartial
				return m.loadSelected(true)
			}
			if k.Type == tea.KeyCtrlN {
				m.continueOnError = !m.continueOnError
				return m, nil
			}
			if k.String() == "x" {
				if !m.previewReady {
					m.err = m.blocked
					return m, nil
				}
				restore := NewRestoreModel(m.cfg)
				restore.returnToList = true
				restore.allowPartial = m.allowPartial
				restore.continueOnError = m.continueOnError
				restore.phase = restorePhasePreview
				restore.events = []store.Event{*m.detail}
				restore.vp = m.vp
				started, cmd := restore.doExecute()
				if started.phase != restorePhaseRunning {
					m.err = started.err
					return m, nil
				}
				app.restore = started
				app.page = pageRestore
				return m, cmd
			}
		}
	}
	if m.phase == listPhaseResults {
		return m, nil
	}
	var cmd tea.Cmd
	m.vp, cmd = m.vp.Update(msg)
	return m, cmd
}

func (m ListModel) updateFilter(msg tea.Msg, app *AppModel) (ListModel, tea.Cmd) {
	if k, ok := msg.(tea.KeyMsg); ok {
		if k.Type == tea.KeyEsc {
			app.page = pageMenu
			return m, nil
		}
		if k.Type == tea.KeyCtrlC {
			return m, tea.Quit
		}
		switch k.Type {
		case tea.KeyTab, tea.KeyDown:
			m.focusNext()
			return m, nil
		case tea.KeyShiftTab, tea.KeyUp:
			m.focusPrev()
			return m, nil
		case tea.KeyEnter:
			if m.focused == listFieldBack {
				app.page = pageMenu
				return m, nil
			}
			if m.focused == listFieldRun {
				return m.doQuery()
			}
			m.focusNext()
			return m, nil
		}
	}
	if int(m.focused) < len(m.inputs) {
		var cmd tea.Cmd
		m.inputs[m.focused], cmd = m.inputs[m.focused].Update(msg)
		return m, cmd
	}
	return m, nil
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
	m.focused = (m.focused + listFieldCount - 1) % listFieldCount
	if int(m.focused) < len(m.inputs) {
		m.inputs[m.focused].Focus()
	}
}

func (m ListModel) doQuery() (ListModel, tea.Cmd) {
	size, err := strconv.Atoi(strings.TrimSpace(m.inputs[listFieldLimit].Value()))
	if err != nil || size < 1 || size > store.MaxPageSize {
		m.err = fmt.Errorf("page size must be 1–%d", store.MaxPageSize)
		return m, nil
	}
	f := store.Filter{SourceID: strings.TrimSpace(m.inputs[listFieldSource].Value()), Schema: strings.TrimSpace(m.inputs[listFieldSchema].Value()), Table: strings.TrimSpace(m.inputs[listFieldTable].Value()), Action: strings.ToUpper(strings.TrimSpace(m.inputs[listFieldAction].Value()))}
	if f.Action != "" && f.Action != "INSERT" && f.Action != "UPDATE" && f.Action != "DELETE" {
		m.err = fmt.Errorf("Action must be INSERT, UPDATE or DELETE")
		return m, nil
	}
	for _, field := range []listFilterField{listFieldFrom, listFieldTo} {
		if v := strings.TrimSpace(m.inputs[field].Value()); v != "" {
			t, err := parseTimeTUI(v)
			if err != nil {
				m.err = err
				return m, nil
			}
			if field == listFieldFrom {
				f.From = t
			} else {
				f.To = t
			}
		}
	}
	v := strings.TrimSpace(m.inputs[listFieldKey].Value())
	if strings.HasPrefix(v, "{") {
		f.Key = v
	} else {
		f.PK = v
	}
	m.filter = f
	m.pageSize = size
	return m.loadPage(pageBookmark{Number: 1}, nil)
}
func (m ListModel) beginLoad() (ListModel, context.Context, uint64) {
	if m.cancel != nil {
		m.cancel()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	m.cancel = cancel
	m.request = nextListRequest.Add(1)
	m.returnPhase = m.phase
	m.phase = listPhaseLoading
	m.err = nil
	return m, ctx, m.request
}
func (m ListModel) loadPage(bookmark pageBookmark, history []pageBookmark) (ListModel, tea.Cmd) {
	m, ctx, id := m.beginLoad()
	path, f, size := m.cfg.SQLite.Path, m.filter, m.pageSize
	return m, func() tea.Msg {
		out := listLoadedMsg{request: id, kind: "page", bookmark: bookmark, history: history}
		st, err := store.New(path)
		if err != nil {
			out.err = err
			return out
		}
		defer st.Close()
		out.page, out.err = st.QueryPage(ctx, f, store.PageRequest{Size: size, Cursor: bookmark.Cursor})
		return out
	}
}
func (m ListModel) loadSelected(preview bool) (ListModel, tea.Cmd) {
	if len(m.events) == 0 {
		return m, nil
	}
	selected := m.events[m.selected]
	m, ctx, id := m.beginLoad()
	path := m.cfg.SQLite.Path
	mapping := m.cfg.SchemaMapping
	partial := m.allowPartial
	width := m.vp.Width
	return m, func() tea.Msg {
		out := listLoadedMsg{request: id, kind: "detail"}
		st, err := store.New(path)
		if err != nil {
			out.err = err
			return out
		}
		defer st.Close()

		inspection, err := st.InspectEvent(ctx, selected.ID, selected.SourceID)
		if err != nil {
			out.err = err
			return out
		}
		e := inspection.Event
		out.event = e
		tx := inspection.Transaction
		out.content = renderEventDetail(e, tx)
		if preview {
			out.kind = "preview"
			opts := executor.Options{Reverse: true, Mapping: mapping, AllowPartialTransactions: partial}
			groups, blocked := operations.PrepareContext(ctx, st, 1, func(int) store.Event { return e }, opts)
			if len(groups) > 0 {
				tx = &groups[0].Transaction
			}
			out.blocked = blocked
			out.ready = blocked == nil
			target := e.SchemaName
			if v := mapping[target]; v != "" {
				target = v
			}
			content := fmt.Sprintf("  Restore preview — event id:%d\n  Source: %s.%s → Target: %s.%s\n", e.ID, e.SchemaName, e.TableName, target, e.TableName) + transactionSummary(e, tx)
			sql, err := operations.SQL(e, opts)
			if err != nil {
				out.ready = false
				out.blocked = err
				content += fmt.Sprintf("  SQL error: %v\n", err)
			} else {
				content += "\n" + trimDisplay(sql, 256*1024) + ";\n"
			}
			if out.blocked != nil {
				content += fmt.Sprintf("\n  Execute blocked: %v\n", out.blocked)
			} else {
				content += "\n  Ready: one target transaction. Press x to execute.\n"
			}
			out.content = content
		}
		out.rawContent = out.content
		out.content = lipgloss.NewStyle().Width(width).Render(out.content)
		return out
	}
}
func (m *ListModel) refreshResults() {
	var sb strings.Builder
	if len(m.events) == 0 {
		sb.WriteString("  No events found.\n")
	}
	for i, e := range m.events {
		marker := "  "
		if i == m.selected {
			marker = "> "
		}
		sb.WriteString(fmt.Sprintf("%sid:%d  %s  %s.%s  %s\n  Source: %s | %s:%d row:%d | key:%s\n", marker, e.ID, e.Action, e.SchemaName, e.TableName, e.Timestamp.Format(time.RFC3339), e.SourceID, e.File, e.EventStartPos, e.RowIndex, trimDisplay(e.PKValue, 160)))
	}
	m.vp.SetContent(sb.String())
	m.vp.SetYOffset(m.selected * 2)
}
func (m *ListModel) SetSize(width, height int) {
	inputWidth := width - 26
	if inputWidth < 12 {
		inputWidth = 12
	}
	if inputWidth > 70 {
		inputWidth = 70
	}
	for i := range m.inputs {
		m.inputs[i].Width = inputWidth
	}
	m.vp.Width = width - 4
	if m.vp.Width < 20 {
		m.vp.Width = 20
	}
	m.vp.Height = height - 13
	if m.vp.Height < 5 {
		m.vp.Height = 5
	}
	if m.phase == listPhaseDetail || m.phase == listPhasePreview {
		offset := m.vp.YOffset
		m.vp.SetContent(lipgloss.NewStyle().Width(m.vp.Width).Render(m.displayRaw))
		m.vp.SetYOffset(offset)
	}
}
func (m ListModel) Render() string {
	var sb strings.Builder
	sb.WriteString(styleTitle.Render("  ☰ List Events  ") + "\n\n")
	switch m.phase {
	case listPhaseFilter:

		for i, label := range []string{"Schema", "Table", "Action", "From", "To", "Page size", "Source ID", "Key / PK"} {
			marker := "  "
			inputStyle := styleValue
			if m.focused == listFilterField(i) {
				marker = "> "
				inputStyle = styleSuccess
			}
			sb.WriteString(fmt.Sprintf("%s %s\n", styleLabel.Render(marker+label), inputStyle.Render(m.inputs[i].View())))
		}
		run, back := "  [ Run Query ]", "  [ Back ]"
		if m.focused == listFieldRun {
			run = styleSuccess.Render(run)
		}
		if m.focused == listFieldBack {
			back = styleMuted.Render(back)
		}
		sb.WriteString("\n" + run + "  " + back + "\n\n" + styleHelp.Render("  tab/↑↓ fields   enter select   esc back"))
	case listPhaseLoading:
		sb.WriteString("  Loading… (esc cancel)\n\n" + m.vp.View())
	case listPhaseResults:
		sb.WriteString(fmt.Sprintf("  Page %d · %d event(s) · selected id:%d\n\n", m.pageNumber, len(m.events), m.selectedID()) + m.vp.View() + "\n\n")
		sb.WriteString(styleHelp.Render("  ↑↓ select   enter detail   r restore preview   n/p pages   home refresh   esc filters   q quit"))
	case listPhaseDetail:
		sb.WriteString(m.vp.View() + "\n\n" + styleHelp.Render("  ↑↓/PgUp/PgDn scroll   r restore preview   esc results   q quit"))
	case listPhasePreview:
		sb.WriteString(fmt.Sprintf("  Partial transactions: %t (ctrl+p)   Continue after rollback: %t (ctrl+n)\n\n", m.allowPartial, m.continueOnError) + m.vp.View() + "\n\n" + styleHelp.Render("  x execute reviewed selection   ctrl+p partial   esc results   q quit"))
	}
	if m.err != nil {
		sb.WriteString("\n\n" + styleDanger.Render(fmt.Sprintf("  ✗ %v", m.err)))
	}
	return sb.String()
}
func (m ListModel) selectedID() int64 {
	if len(m.events) == 0 {
		return 0
	}
	return m.events[m.selected].ID
}

func transactionSummary(e store.Event, t *transactions.Transaction) string {
	if t == nil {
		return "  Transaction: legacy/unknown membership; execute requires rescan.\n"
	}
	end := "open"
	if t.End != nil {
		end = fmt.Sprintf("%s:%d", t.End.File, t.End.Pos)
	}
	return fmt.Sprintf("  Transaction: %s\n  Status: %s · GTID:%s · selected:1/%d · ordinal:%d\n  Bounds: %s:%d → %s · unsupported:%s\n", t.ID, t.Status, t.GTID, t.RowCount, e.TransactionOrdinal, t.Start.File, t.Start.Pos, end, t.Unsupported)
}
func renderEventDetail(e store.Event, t *transactions.Transaction) string {
	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("  Event id:%d · %s · %s.%s\n  Source: %s | %s:%d row:%d\n", e.ID, e.Action, e.SchemaName, e.TableName, e.SourceID, e.File, e.EventStartPos, e.RowIndex) + fmt.Sprintf("  Time: %s\n", e.Timestamp.Format(time.RFC3339)) + transactionSummary(e, t))

	if e.Snapshot != nil {
		for _, key := range []struct{ label, raw string }{{"before", e.BeforeKeyJSON}, {"after", e.AfterKeyJSON}} {
			value, err := metadata.KeyFilterJSON(key.raw)
			if err == nil && value != "" {
				sb.WriteString(fmt.Sprintf("  Key %s (filter JSON): %s\n", key.label, trimDisplay(value, 2048)))
			}
		}
	}
	sb.WriteString(fmt.Sprintf("\n  Metadata: %s (%s)\n  * changed column; [PK n] is declared key order.\n", e.MetadataStatus, e.SnapshotOrigin))
	before, after := rowdata.Row{}, rowdata.Row{}
	var err error
	if e.BeforeJSON != "" {
		before, err = rowdata.Decode(e.BeforeJSON, e.RowEncodingVersion)
		if err != nil {
			return sb.String() + fmt.Sprintf("  Before image: %v", err)
		}
	}
	if e.AfterJSON != "" {
		after, err = rowdata.Decode(e.AfterJSON, e.RowEncodingVersion)
		if err != nil {
			return sb.String() + fmt.Sprintf("  After image: %v", err)
		}
	}
	keys := rowdata.Row{}
	for k := range before {
		keys[k] = rowdata.Value{}
	}
	for k := range after {
		keys[k] = rowdata.Value{}
	}
	names := keys.Keys()
	if e.Snapshot != nil {
		names = nil
		for _, col := range e.Snapshot.Columns {
			names = append(names, col.Name)
		}
	}
	pk := map[string]int{}
	if e.Snapshot != nil {
		for _, col := range e.Snapshot.Columns {
			if col.PKOrdinal > 0 {
				pk[col.Name] = col.PKOrdinal
			}
		}
	}
	for i, name := range names {
		if sb.Len() > 256*1024 {
			sb.WriteString(fmt.Sprintf("\n  … %d columns omitted from display.\n", len(names)-i))
			break
		}
		a, aOK := before[name]
		b, bOK := after[name]
		marker := " "
		if aOK != bOK || a != b {
			marker = "*"
		}
		label := trimDisplay(name, 256)
		if n := pk[name]; n > 0 {
			label += fmt.Sprintf(" [PK %d]", n)
		}
		sb.WriteString(fmt.Sprintf("\n  %s %s\n    before: %s\n    after : %s\n", marker, label, displayCell(a, aOK), displayCell(b, bOK)))
	}
	return sb.String()
}
func displayCell(v rowdata.Value, present bool) string {
	if !present {
		return "(not recorded)"
	}
	kind := v.Type
	if v.Charset != "" {
		kind += "/" + v.Charset
	}
	return trimDisplay(v.Display(), 2048) + " [" + kind + "]"
}
func trimDisplay(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.ValidString(s[:max]) {
		max--
	}
	return s[:max] + " … (display truncated)"
}
