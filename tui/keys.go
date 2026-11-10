package tui

import "github.com/charmbracelet/bubbles/key"

type KeyMap struct {
	NextPage     key.Binding
	PreviousPage key.Binding
	Refresh      key.Binding
	Restore      key.Binding
	Up           key.Binding
	Down         key.Binding
	Enter        key.Binding
	Back         key.Binding
	Quit         key.Binding
	Tab          key.Binding
	Help         key.Binding
}

var DefaultKeyMap = KeyMap{
	NextPage:     key.NewBinding(key.WithKeys("n", "right"), key.WithHelp("n", "next page")),
	PreviousPage: key.NewBinding(key.WithKeys("p", "left"), key.WithHelp("p", "previous page")),
	Refresh:      key.NewBinding(key.WithKeys("home", "f5"), key.WithHelp("home", "refresh")),
	Restore:      key.NewBinding(key.WithKeys("r"), key.WithHelp("r", "restore preview")),
	Up: key.NewBinding(
		key.WithKeys("up", "k"),
		key.WithHelp("↑/k", "up"),
	),
	Down: key.NewBinding(
		key.WithKeys("down", "j"),
		key.WithHelp("↓/j", "down"),
	),
	Enter: key.NewBinding(
		key.WithKeys("enter"),
		key.WithHelp("enter", "select"),
	),
	Back: key.NewBinding(
		key.WithKeys("esc", "backspace"),
		key.WithHelp("esc", "back"),
	),
	Quit: key.NewBinding(
		key.WithKeys("ctrl+c", "q"),
		key.WithHelp("q", "quit"),
	),
	Tab: key.NewBinding(
		key.WithKeys("tab"),
		key.WithHelp("tab", "next field"),
	),
	Help: key.NewBinding(
		key.WithKeys("?"),
		key.WithHelp("?", "help"),
	),
}
