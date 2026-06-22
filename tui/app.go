package tui

import (
	"fmt"

	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/textinput"
	tea "github.com/charmbracelet/bubbletea"
	"binlog-explorer/config"
)

type page int

const (
	pageMenu page = iota
	pageScan
	pageList
	pageRestore
	pageRecover
	pageSettings
	pageQuit
)

type AppModel struct {
	page       page
	menuCursor int
	settings   SettingsModel
	scan       ScanModel
	list       ListModel
	restore    RestoreModel
	recover    RecoverModel
	cfg        *config.Config
	cfgPath    string
	width      int
	height     int
}

func NewApp(cfg *config.Config, cfgPath string) AppModel {
	return AppModel{
		page:     pageMenu,
		settings: NewSettingsModel(cfg),
		scan:     NewScanModel(cfg),
		list:     NewListModel(cfg),
		restore:  NewRestoreModel(cfg),
		recover:  NewRecoverModel(cfg),
		cfg:      cfg,
		cfgPath:  cfgPath,
	}
}

func (m AppModel) Init() tea.Cmd {
	return textinput.Blink
}

func (m AppModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.width = msg.Width
		m.height = msg.Height
		m.scan.SetSize(msg.Width, msg.Height)
		m.list.SetSize(msg.Width, msg.Height)
		m.restore.SetSize(msg.Width, msg.Height)
		m.recover.SetSize(msg.Width, msg.Height)
		return m, nil
	}

	switch m.page {
	case pageMenu:
		if msg, ok := msg.(tea.KeyMsg); ok {
			return m.updateMenu(msg)
		}
	case pageSettings:
		if msg, ok := msg.(tea.KeyMsg); ok {
			return m.updateSettings(msg)
		}

	case pageScan:
		var cmd tea.Cmd
		m.scan, cmd = m.scan.Update(msg, &m)
		return m, cmd

	case pageList:
		var cmd tea.Cmd
		m.list, cmd = m.list.Update(msg, &m)
		return m, cmd

	case pageRestore:
		var cmd tea.Cmd
		m.restore, cmd = m.restore.Update(msg, &m)
		return m, cmd

	case pageRecover:
		var cmd tea.Cmd
		m.recover, cmd = m.recover.Update(msg, &m)
		return m, cmd
	}

	return m, nil
}

func (m AppModel) updateMenu(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch {
	case key.Matches(msg, DefaultKeyMap.Quit):
		return m, tea.Quit

	case key.Matches(msg, DefaultKeyMap.Up):
		if m.menuCursor > 0 {
			m.menuCursor--
		}

	case key.Matches(msg, DefaultKeyMap.Down):
		if m.menuCursor < len(menuItems)-1 {
			m.menuCursor++
		}

	case key.Matches(msg, DefaultKeyMap.Enter):
		selected := menuItems[m.menuCursor]
		switch selected.Page {
		case pageQuit:
			return m, tea.Quit
		case pageSettings:
			m.settings = NewSettingsModel(m.cfg)
			m.page = pageSettings
		case pageScan:
			m.scan = NewScanModel(m.cfg)
			m.scan.SetSize(m.width, m.height)
			m.page = pageScan
		case pageList:
			m.list = NewListModel(m.cfg)
			m.list.SetSize(m.width, m.height)
			m.page = pageList
		case pageRestore:
			m.restore = NewRestoreModel(m.cfg)
			m.restore.SetSize(m.width, m.height)
			m.page = pageRestore
		case pageRecover:
			m.recover = NewRecoverModel(m.cfg)
			m.recover.SetSize(m.width, m.height)
			m.page = pageRecover
		default:
			m.page = selected.Page
		}
	}
	return m, nil
}

func (m AppModel) updateSettings(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	// Esc selalu back ke menu
	if msg.Type == tea.KeyEsc {
		m.page = pageMenu
		return m, nil
	}
	if msg.Type == tea.KeyCtrlC {
		return m, tea.Quit
	}

	inputFocused := int(m.settings.focused) < len(m.settings.inputs)
	if !inputFocused {
		// Fokus di tombol Save/Back — navigasi penuh aktif
		switch {
		case key.Matches(msg, DefaultKeyMap.Up):
			m.settings.FocusPrev()
			return m, nil
		case key.Matches(msg, DefaultKeyMap.Down), key.Matches(msg, DefaultKeyMap.Tab):
			m.settings.FocusNext()
			return m, nil
		case key.Matches(msg, DefaultKeyMap.Enter):
			if m.settings.IsOnSave() {
				m.settings.ToConfig(m.cfg)
				err := config.Save(m.cfg, m.cfgPath)
				if err != nil {
					m.settings.err = err
				} else {
					m.settings.saved = true
					m.settings.err = nil
				}
				return m, nil
			}
			if m.settings.IsOnBack() {
				m.page = pageMenu
				return m, nil
			}
			return m, nil
		}
	} else {
		// Input sedang focused — hanya Tab/Up/Down/Enter untuk pindah field
		switch msg.Type {
		case tea.KeyTab:
			m.settings.FocusNext()
			return m, nil
		case tea.KeyUp:
			m.settings.FocusPrev()
			return m, nil
		case tea.KeyDown:
			m.settings.FocusNext()
			return m, nil
		case tea.KeyEnter:
			m.settings.FocusNext()
			return m, nil
		}
	}

	// Forward ke input yang sedang fokus
	if int(m.settings.focused) < len(m.settings.inputs) {
		var cmd tea.Cmd
		m.settings.inputs[m.settings.focused], cmd = m.settings.inputs[m.settings.focused].Update(msg)
		return m, cmd
	}

	return m, nil
}

func (m AppModel) View() string {
	switch m.page {
	case pageMenu:
		return renderMenu(m.menuCursor, m.width)
	case pageSettings:
		return m.settings.Render()
	case pageScan:
		return m.scan.Render()
	case pageList:
		return m.list.Render()
	case pageRestore:
		return m.restore.Render()
	case pageRecover:
		return m.recover.Render()
	default:
		return fmt.Sprintf(
			"\n%s\n\n%s\n\n%s",
			styleTitle.Render(fmt.Sprintf("  %s  ", menuItems[m.menuCursor].Label)),
			styleMuted.Render("  Coming soon..."),
			styleHelp.Render("  esc back   q quit"),
		)
	}
}

func Run(cfg *config.Config, cfgPath string) error {
	p := tea.NewProgram(
		NewApp(cfg, cfgPath),
		tea.WithAltScreen(),
	)
	_, err := p.Run()
	return err
}