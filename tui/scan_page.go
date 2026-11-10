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
	"github.com/charmbracelet/lipgloss"
	_ "github.com/go-sql-driver/mysql"

	"binlog-explorer/config"
	"binlog-explorer/metadata"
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
	folderInput   textinput.Model
	sourceInput   textinput.Model
	sourceFocused bool
	clearIndex    bool
	phase         scanPhase
	vp            viewport.Model
	lines         []string
	err           error
	cfg           *config.Config
	// channel that the background goroutine writes to
	ch <-chan tea.Msg
}

func NewScanModel(cfg *config.Config) ScanModel {
	ti := textinput.New()
	ti.Placeholder = "/var/lib/mysql"
	ti.Focus()
	ti.Width = 40

	vp := viewport.New(80, 20)
	si := textinput.New()
	si.Placeholder = "(canonical folder hash if empty)"
	si.SetValue(cfg.SourceID)
	si.Width = 40
	return ScanModel{
		folderInput: ti,
		sourceInput: si,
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
		// Tab selects folder/source; Enter starts scanning from either field.
		switch msg.Type {
		case tea.KeyTab, tea.KeyShiftTab:
			m.sourceFocused = !m.sourceFocused
			if m.sourceFocused {
				m.folderInput.Blur()
				m.sourceInput.Focus()
			} else {
				m.sourceInput.Blur()
				m.folderInput.Focus()
			}
			return m, nil
		case tea.KeyEnter:
			dir := strings.TrimSpace(m.folderInput.Value())
			if dir == "" {
				m.err = fmt.Errorf("folder path cannot be empty")
				return m, nil
			}
			source, err := store.SourceID(dir, m.sourceInput.Value())
			if err != nil {
				m.err = err
				return m, nil
			}
			m.cfg.SourceID = source
			m.sourceInput.SetValue(source)
			m.err = nil
			m.phase = scanPhaseRunning
			m.lines = []string{}
			ch := make(chan tea.Msg, 256)
			m.ch = ch
			scanConfig := *m.cfg
			go runScanWorker(dir, &scanConfig, m.clearIndex, ch)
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
	if m.sourceFocused {
		m.sourceInput, cmd = m.sourceInput.Update(msg)
	} else {
		m.folderInput, cmd = m.folderInput.Update(msg)
	}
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
		m.refreshLog()
		m.vp.GotoBottom()
		return m, drainScanChannel(m.ch)
	case scanDoneMsg:
		m.phase = scanPhaseDone
		if msg.err != nil {
			m.err = msg.err
		} else {
			m.lines = append(m.lines, "")
			m.lines = append(m.lines, "✓ Scan complete!")
		}
		m.refreshLog()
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
	if err := cfg.Normalize(); err != nil {
		done(err)
		return
	}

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
	if err := st.RequireCurrent(); err != nil {
		done(err)
		return
	}
	source, err := store.SourceID(dir, cfg.SourceID)
	if err != nil {
		done(err)
		return
	}

	emit(fmt.Sprintf("Found %d binlog file(s) in %s", len(files), dir))
	emit("Source ID: " + source)
	emit(fmt.Sprintf("Workers: %d (requested: %d; source order)", cfg.Scan.EffectiveWorkers(), cfg.Scan.Workers))
	emit(fmt.Sprintf("Batch: %d rows / %d MiB; Go memory target: %d MiB", cfg.Scan.BatchRows, cfg.Scan.BatchBytesMB, cfg.Resources.MaxMemoryMB))
	emit("")

	type result struct {
		scan parser.ScanResult
		file string
		err  error
	}

	var history *metadata.History
	if cfg.MetadataFile != "" {
		history, err = metadata.LoadHistory(cfg.MetadataFile)
		if err != nil {
			done(err)
			return
		}
	}
	workers := cfg.Scan.EffectiveWorkers()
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
			var blocked bool
			for f := range fileCh {
				base := filepath.Base(f)
				var scanned parser.ScanResult
				var scanErr error
				if blocked {
					scanErr = fmt.Errorf("preceding file failed or is pending; finish it before advancing source")
				} else {
					scanned, scanErr = parser.ScanFile(f, db, cfg.MySQL.DSN(), cfg.SchemaMapping, st,
						parser.ScanOptions{SourceID: source, Clear: clearIdx, History: history, BatchRows: cfg.Scan.BatchRows, BatchBytes: cfg.Scan.BatchBytesMB * config.MiB}, nil)
				}
				blocked = blocked || scanErr != nil || scanned.Pending
				n := int(doneCount.Add(1))
				status := fmt.Sprintf("%d new events", scanned.AddedEvents)
				if scanned.Unchanged {
					status = "unchanged"
				}
				if scanned.Pending {
					status += " (pending trailing event)"
				}
				if scanErr != nil {
					status += " (failed; checkpoint retained)"
				}
				emit(fmt.Sprintf("[%d/%d] %-38s %s", n, len(files), base, status))
				resultCh <- result{file: base, scan: scanned, err: scanErr}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(resultCh)
	}()

	totalEvents := 0
	var failureSamples []string
	failCount, pendingCount, unchangedCount := 0, 0, 0
	for r := range resultCh {
		if r.scan.Pending {
			pendingCount++
		}
		if r.scan.Unchanged {
			unchangedCount++
		}
		totalEvents += r.scan.AddedEvents
		if r.err != nil {
			emit(fmt.Sprintf("✗ FAIL %s: %v", r.file, r.err))
			if len(failureSamples) < 3 {
				failureSamples = append(failureSamples, fmt.Sprintf("  %s: %v", r.file, r.err))
			}
			failCount++
		}
	}

	summary, err := st.Summary()
	if err != nil {
		done(fmt.Errorf("scan summary: %w", err))
		return
	}
	emit("")
	emit("────────────────────────────────────────────────────")
	emit(fmt.Sprintf("  Files   : %d  (ok: %d, fail: %d)", len(files), len(files)-failCount, failCount))
	emit(fmt.Sprintf("  New events: %d", totalEvents))
	emit(fmt.Sprintf("  Unchanged: %d  Pending: %d", unchangedCount, pendingCount))
	emit(fmt.Sprintf("  INSERT  : %d  UPDATE : %d  DELETE : %d",
		summary["INSERT"], summary["UPDATE"], summary["DELETE"]))
	if failCount > 0 {
		emit("  Failure examples (scroll up for all):")
		for _, sample := range failureSamples {
			emit(sample)
		}
		done(fmt.Errorf("scan failed for %d file(s)", failCount))
		return
	}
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
		if _, _, err := store.FileSequence(name); err == nil {
			files = append(files, filepath.Join(dir, name))
		}
	}
	sort.Slice(files, func(i, j int) bool {
		pi, si, _ := store.FileSequence(filepath.Base(files[i]))
		pj, sj, _ := store.FileSequence(filepath.Base(files[j]))
		if pi != pj {
			return pi < pj
		}
		return si < sj
	})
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
	if len(m.lines) > 0 {
		m.refreshLog()
	}
}

func (m *ScanModel) refreshLog() {
	// Wrap diagnostic lines so table names and the actual cause remain visible
	// in narrow terminals instead of being cropped by the viewport.
	m.vp.SetContent(lipgloss.NewStyle().Width(m.vp.Width).Render(strings.Join(m.lines, "\n")))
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
		folderStyle, sourceStyle := styleBoxActive, styleBox
		if m.sourceFocused {
			folderStyle, sourceStyle = styleBox, styleBoxActive
		}
		sb.WriteString(folderStyle.Render(m.folderInput.View()))
		sb.WriteString("\n\n")
		sb.WriteString(styleLabel.Render("  Source ID"))
		sb.WriteString("  " + sourceStyle.Render(m.sourceInput.View()))
		sb.WriteString("\n\n")
		sb.WriteString(styleMuted.Render("  " + clearLabel))
		sb.WriteString("\n\n")
		if m.err != nil {
			sb.WriteString(styleDanger.Render(fmt.Sprintf("  ✗ %v", m.err)))
			sb.WriteString("\n\n")
		}
		sb.WriteString(styleHelp.Render("  tab switch field   enter run   ctrl+x toggle-clear   esc back   ctrl+c quit"))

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
