package tui

import "github.com/charmbracelet/lipgloss"

var (
	colorPrimary  = lipgloss.Color("#00D7FF")
	colorSuccess  = lipgloss.Color("#00FF87")
	colorWarning  = lipgloss.Color("#FFD700")
	colorDanger   = lipgloss.Color("#FF5F5F")
	colorMuted    = lipgloss.Color("#626262")
	colorBg       = lipgloss.Color("#1C1C1C")
	colorSelected = lipgloss.Color("#00D7FF")

	styleTitle = lipgloss.NewStyle().
			Bold(true).
			Foreground(colorPrimary).
			BorderStyle(lipgloss.RoundedBorder()).
			BorderForeground(colorPrimary).
			Padding(0, 2)

	styleSubtitle = lipgloss.NewStyle().
			Foreground(colorMuted).
			Italic(true)

	styleMenuItem = lipgloss.NewStyle().
			Padding(0, 2)

	styleMenuItemSelected = lipgloss.NewStyle().
				Foreground(colorSelected).
				Bold(true).
				Padding(0, 2)

	styleMenuItemIcon = lipgloss.NewStyle().
				Foreground(colorPrimary)

	styleSuccess = lipgloss.NewStyle().
			Foreground(colorSuccess).
			Bold(true)

	styleWarning = lipgloss.NewStyle().
			Foreground(colorWarning)

	styleDanger = lipgloss.NewStyle().
			Foreground(colorDanger).
			Bold(true)

	styleMuted = lipgloss.NewStyle().
			Foreground(colorMuted)

	styleBox = lipgloss.NewStyle().
			BorderStyle(lipgloss.RoundedBorder()).
			BorderForeground(colorMuted).
			Padding(1, 2)

	styleBoxActive = lipgloss.NewStyle().
			BorderStyle(lipgloss.RoundedBorder()).
			BorderForeground(colorPrimary).
			Padding(1, 2)

	styleLabel = lipgloss.NewStyle().
			Foreground(colorMuted).
			Width(20)

	styleValue = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#FFFFFF")).
			Bold(true)

	styleHelp = lipgloss.NewStyle().
			Foreground(colorMuted).
			Italic(true)

	styleBadgeInsert = lipgloss.NewStyle().
				Background(lipgloss.Color("#00875F")).
				Foreground(lipgloss.Color("#FFFFFF")).
				Bold(true).
				Padding(0, 1)

	styleBadgeUpdate = lipgloss.NewStyle().
				Background(lipgloss.Color("#875F00")).
				Foreground(lipgloss.Color("#FFFFFF")).
				Bold(true).
				Padding(0, 1)

	styleBadgeDelete = lipgloss.NewStyle().
				Background(lipgloss.Color("#875F5F")).
				Foreground(lipgloss.Color("#FFFFFF")).
				Bold(true).
				Padding(0, 1)
)

func badgeAction(action string) string {
	switch action {
	case "INSERT":
		return styleBadgeInsert.Render("INSERT")
	case "UPDATE":
		return styleBadgeUpdate.Render("UPDATE")
	case "DELETE":
		return styleBadgeDelete.Render("DELETE")
	default:
		return action
	}
}