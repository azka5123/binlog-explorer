package tui

import (
	"fmt"
	"strings"
)

type MenuItem struct {
	Icon  string
	Label string
	Desc  string
	Page  page
}

var menuItems = []MenuItem{
	{
		Icon:  "⟳",
		Label: "Scan Binlog",
		Desc:  "Scan folder binlog dan index ke SQLite",
		Page:  pageScan,
	},
	{
		Icon:  "☰",
		Label: "List Events",
		Desc:  "Lihat dan filter event dari index",
		Page:  pageList,
	},
	{
		Icon:  "↩",
		Label: "Restore",
		Desc:  "Revert perubahan spesifik (undo)",
		Page:  pageRestore,
	},
	{
		Icon:  "▶",
		Label: "Recover",
		Desc:  "Replay ulang event setelah DB crash",
		Page:  pageRecover,
	},
	{
		Icon:  "⚙",
		Label: "Settings",
		Desc:  "Konfigurasi DB dan aplikasi",
		Page:  pageSettings,
	},
	{
		Icon:  "✕",
		Label: "Quit",
		Desc:  "Keluar dari aplikasi",
		Page:  pageQuit,
	},
}

func renderMenu(cursor int, width int) string {
	var sb strings.Builder

	sb.WriteString(styleTitle.Render("  Binlog Explorer  "))
	sb.WriteString("\n")
	sb.WriteString(styleSubtitle.Render("  MySQL Binlog Recovery Tool"))
	sb.WriteString("\n\n")

	for i, item := range menuItems {
		icon := styleMenuItemIcon.Render(item.Icon)
		line := fmt.Sprintf("%s  %-12s  %s",
			icon,
			item.Label,
			styleMuted.Render(item.Desc),
		)

		if i == cursor {
			sb.WriteString(styleMenuItemSelected.Render("▸ " + line))
		} else {
			sb.WriteString(styleMenuItem.Render("  " + line))
		}
		sb.WriteString("\n")
	}

	sb.WriteString("\n")
	sb.WriteString(styleHelp.Render("  ↑↓ navigate   enter select   q quit"))

	return sb.String()
}