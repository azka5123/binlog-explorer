package tui

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	_ "github.com/go-sql-driver/mysql"

	"binlog-explorer/config"
	"binlog-explorer/parser"
	"binlog-explorer/store"
)

// ── Tea messages ──────────────────────────────────────────────────────────────

type scanProgressMsg string // one log line
type scanDoneMsg struct{ err error }

// ── Scan page model ───────────────────────────────────────────────────────────

type scanPhase int

const (
	scanPhaseForm    scanPhase = iota
	scanPhaseRunning           // goroutine running, draining ch
	scanPhaseDone
)

type ScanModel struct {
	folderInput textinput.Model
	clearIndex  bool
	phase       scanPhase
	vp          viewport.Model
	lines       []string
	err         error
	cfg         *config.Config
	// channel that the background goroutine writes to
	ch <-chan tea.Msg
}

func NewScanModel(cfg *config.Config) ScanModel {
	ti := textinput.New()
	ti.Placeholder = "/var/lib/mysql"
	ti.Focus()
	ti.Width = 40

	vp := viewport.New(80, 20)
	return ScanModel{
		folderInput: ti,
		cfg:         cfg,
		phase:       scanPhaseForm,
		vp:          vp,
	}
}

// ── Update ────────────────────────────────────────────────────────────────────

func (m ScanModel) Update(msg tea.Msg, app *AppModel) (ScanModel, tea.Cmd) {
	switch m.phase {
	case scanPhaseForm:
		return m.updateForm(msg, app)
	case scanPhaseRunning:
		return m.updateRunning(msg, app)
	case scanPhaseDone:
		return m.updateDone(msg, app)
	}
	return m, nil
}

func (m ScanModel) updateForm(msg tea.Msg, app *AppModel) (ScanModel, tea.Cmd) {
	if msg, ok := msg.(tea.KeyMsg); ok {
		// Esc selalu back ke menu, tidak peduli input focused atau tidak
		if msg.Type == tea.KeyEsc {
			app.page = pageMenu
			return m, nil
		}
		// Ctrl+C selalu quit
		if msg.Type == tea.KeyCtrlC {
			return m, tea.Quit
		}
		// Hotkey c dan Enter hanya aktif saat input TIDAK focused (cursor di luar)
		// Tapi karena hanya ada 1 input di sini, kita pakai flag inputFocused
		// Input selalu focused di form ini — jadi c dan Enter ditangani berbeda:
		switch msg.Type {
		case tea.KeyEnter:
			dir := strings.TrimSpace(m.folderInput.Value())
			if dir == "" {
				m.err = fmt.Errorf("folder path cannot be empty")
				return m, nil
			}
			m.err = nil
			m.phase = scanPhaseRunning
			m.lines = []string{}
			ch := make(chan tea.Msg, 256)
			m.ch = ch
			go runScanWorker(dir, m.cfg, m.clearIndex, ch)
			return m, drainScanChannel(ch)
		}
		// Toggle clear hanya via Alt+C atau saat input tidak focused
		// Gunakan ctrl+x sebagai toggle supaya tidak bentrok dengan typing
		if msg.Type == tea.KeyCtrlX {
			m.clearIndex = !m.clearIndex
			return m, nil
		}
	}
	// Forward semua key lain ke textinput (termasuk backspace, huruf, dll)
	var cmd tea.Cmd
	m.folderInput, cmd = m.folderInput.Update(msg)
	return m, cmd
}

func (m ScanModel) updateRunning(msg tea.Msg, app *AppModel) (ScanModel, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		if key.Matches(msg, DefaultKeyMap.Quit) {
			return m, tea.Quit
		}
	case scanProgressMsg:
		m.lines = append(m.lines, string(msg))
		m.vp.SetContent(strings.Join(m.lines, "\n"))
		m.vp.GotoBottom()
		return m, drainScanChannel(m.ch)
	case scanDoneMsg:
		m.phase = scanPhaseDone
		if msg.err != nil {
			m.err = msg.err
			m.lines = append(m.lines, fmt.Sprintf("✗ %v", msg.err))
		} else {
			m.lines = append(m.lines, "")
			m.lines = append(m.lines, "✓ Scan complete!")
		}
		m.vp.SetContent(strings.Join(m.lines, "\n"))
		m.vp.GotoBottom()
		return m, nil
	}
	var cmd tea.Cmd
	m.vp, cmd = m.vp.Update(msg)
	return m, cmd
}

func (m ScanModel) updateDone(msg tea.Msg, app *AppModel) (ScanModel, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch {
		case key.Matches(msg, DefaultKeyMap.Back):
			app.page = pageMenu
			return m, nil
		case key.Matches(msg, DefaultKeyMap.Quit):
			return m, tea.Quit
		}
	}
	var cmd tea.Cmd
	m.vp, cmd = m.vp.Update(msg)
	return m, cmd
}

// drainScanChannel returns a Cmd that reads the next message from ch.
func drainScanChannel(ch <-chan tea.Msg) tea.Cmd {
	return func() tea.Msg {
		return <-ch
	}
}

// ── Background worker ─────────────────────────────────────────────────────────

func runScanWorker(dir string, cfg *config.Config, clearIdx bool, ch chan<- tea.Msg) {
	emit := func(line string) { ch <- scanProgressMsg(line) }
	done := func(err error) { ch <- scanDoneMsg{err}; close(ch) }

	parser.ClearCache()

	files, err := scanFindBinlogFiles(dir)
	if err != nil {
		done(fmt.Errorf("scan folder: %w", err))
		return
	}
	if len(files) == 0 {
		done(fmt.Errorf("no binlog files found in: %s", dir))
		return
	}

	db, err := sql.Open("mysql", cfg.MySQL.DSN())
	if err != nil {
		done(fmt.Errorf("open mysql: %w", err))
		return
	}
	defer db.Close()

	st, err := store.New(cfg.SQLite.Path)
	if err != nil {
		done(fmt.Errorf("open store: %w", err))
		return
	}
	defer st.Close()

	emit(fmt.Sprintf("Found %d binlog file(s) in %s", len(files), dir))
	emit("")

	type result struct {
		events  []store.Event
		file    string
		err     error
		skipped bool
	}

	const workers = 4
	fileCh := make(chan string, len(files))
	for _, f := range files {
		fileCh <- f
	}
	close(fileCh)

	resultCh := make(chan result, workers*2)
	var doneCount atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for f := range fileCh {
				base := filepath.Base(f)
				if !clearIdx && st.IsFileScanned(base) {
					n := int(doneCount.Add(1))
					emit(fmt.Sprintf("[%d/%d] %-38s skip", n, len(files), base))
					resultCh <- result{file: base, skipped: true}
					continue
				}
				if clearIdx {
					_ = st.ClearFile(base)
				}
				events, parseErr := parser.ParseFile(f, db, cfg.MySQL.DSN(), cfg.SchemaMapping, nil)
				n := int(doneCount.Add(1))
				if parseErr != nil {
					emit(fmt.Sprintf("[%d/%d] %-38s ✗ %v", n, len(files), base, parseErr))
				} else {
					emit(fmt.Sprintf("[%d/%d] %-38s %d events", n, len(files), base, len(events)))
				}
				resultCh <- result{file: base, events: events, err: parseErr}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(resultCh)
	}()

	totalEvents := 0
	failCount := 0
	for r := range resultCh {
		if r.skipped {
			continue
		}
		if r.err != nil {
			failCount++
			continue
		}
		if err := st.InsertBatch(r.events); err != nil {
			emit(fmt.Sprintf("✗ FAIL write %s: %v", r.file, err))
			failCount++
			continue
		}
		_ = st.MarkFileScanned(r.file, len(r.events))
		totalEvents += len(r.events)
	}

	summary, _ := st.Summary()
	emit("")
	emit("────────────────────────────────────────────────────")
	emit(fmt.Sprintf("  Files   : %d  (fail: %d)", len(files)-failCount, failCount))
	emit(fmt.Sprintf("  Events  : %d", totalEvents))
	emit(fmt.Sprintf("  INSERT  : %d  UPDATE : %d  DELETE : %d",
		summary["INSERT"], summary["UPDATE"], summary["DELETE"]))
	done(nil)
}

func scanFindBinlogFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasPrefix(name, "mysql-bin.") || strings.HasPrefix(name, "binlog.") {
			files = append(files, filepath.Join(dir, name))
		}
	}
	sort.Strings(files)
	return files, nil
}

// ── View ──────────────────────────────────────────────────────────────────────

func (m *ScanModel) SetSize(width, height int) {
	m.vp.Width = width - 4
	if m.vp.Width < 20 {
		m.vp.Width = 20
	}
	m.vp.Height = height - 12
	if m.vp.Height < 5 {
		m.vp.Height = 5
	}
}

func (m ScanModel) Render() string {
	var sb strings.Builder
	sb.WriteString(styleTitle.Render("  ⟳ Scan Binlog  "))
	sb.WriteString("\n\n")

	switch m.phase {
	case scanPhaseForm:
		clearLabel := "[ ] clear existing index  (ctrl+x to toggle)"
		if m.clearIndex {
			clearLabel = "[x] clear existing index  (ctrl+x to toggle)"
		}
		sb.WriteString(styleLabel.Render("  Binlog Folder"))
		sb.WriteString("  ")
		sb.WriteString(styleBoxActive.Render(m.folderInput.View()))
		sb.WriteString("\n\n")
		sb.WriteString(styleMuted.Render("  " + clearLabel))
		sb.WriteString("\n\n")
		if m.err != nil {
			sb.WriteString(styleDanger.Render(fmt.Sprintf("  ✗ %v", m.err)))
			sb.WriteString("\n\n")
		}
		sb.WriteString(styleHelp.Render("  enter run   ctrl+x toggle-clear   esc back   ctrl+c quit"))

	case scanPhaseRunning:
		sb.WriteString(styleMuted.Render("  Scanning..."))
		sb.WriteString("\n\n")
		sb.WriteString(m.vp.View())

	case scanPhaseDone:
		sb.WriteString(m.vp.View())
		sb.WriteString("\n\n")
		if m.err != nil {
			sb.WriteString(styleDanger.Render(fmt.Sprintf("  ✗ %v", m.err)))
		} else {
			sb.WriteString(styleSuccess.Render("  ✓ Scan complete"))
		}
		sb.WriteString("\n")
		sb.WriteString(styleHelp.Render("  ↑↓ scroll   esc back   q quit"))
	}
	return sb.String()
}