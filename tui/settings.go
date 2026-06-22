package tui

import (
	"fmt"
	"strings"

	"github.com/charmbracelet/bubbles/textinput"
	"binlog-explorer/config"
)

type settingsField int

const (
	fieldHost settingsField = iota
	fieldPort
	fieldUser
	fieldPassword
	fieldDatabase
	fieldSQLitePath
	fieldSchemaFrom
	fieldSchemaTo
	fieldSave
	fieldBack
	fieldCount
)

type SettingsModel struct {
	inputs  []textinput.Model
	focused settingsField
	saved   bool
	err     error
}

func NewSettingsModel(cfg *config.Config) SettingsModel {
	inputs := make([]textinput.Model, int(fieldCount)-2) // -2 karena Save & Back bukan input

	fields := []struct {
		placeholder string
		value       string
		echo        textinput.EchoMode
	}{
		{"127.0.0.1", cfg.MySQL.Host, textinput.EchoNormal},
		{"3306", fmt.Sprintf("%d", cfg.MySQL.Port), textinput.EchoNormal},
		{"root", cfg.MySQL.User, textinput.EchoNormal},
		{"password", cfg.MySQL.Password, textinput.EchoPassword},
		{"database", cfg.MySQL.Database, textinput.EchoNormal},
		{"binlog.db", cfg.SQLite.Path, textinput.EchoNormal},
		{"singkil", firstKey(cfg.SchemaMapping), textinput.EchoNormal},
		{"sik_singkil2", firstVal(cfg.SchemaMapping), textinput.EchoNormal},
	}

	for i, f := range fields {
		t := textinput.New()
		t.Placeholder = f.placeholder
		t.SetValue(f.value)
		t.EchoMode = f.echo
		t.Width = 30
		if i == 0 {
			t.Focus()
		}
		inputs[i] = t
	}

	return SettingsModel{
		inputs:  inputs,
		focused: 0,
	}
}

func (s *SettingsModel) FocusNext() {
	if int(s.focused) < len(s.inputs) {
		s.inputs[s.focused].Blur()
	}
	s.focused = (s.focused + 1) % fieldCount
	if int(s.focused) < len(s.inputs) {
		s.inputs[s.focused].Focus()
	}
}

func (s *SettingsModel) FocusPrev() {
	if int(s.focused) < len(s.inputs) {
		s.inputs[s.focused].Blur()
	}
	if s.focused == 0 {
		s.focused = fieldCount - 1
	} else {
		s.focused--
	}
	if int(s.focused) < len(s.inputs) {
		s.inputs[s.focused].Focus()
	}
}

func (s *SettingsModel) IsOnSave() bool {
	return s.focused == fieldSave
}

func (s *SettingsModel) IsOnBack() bool {
	return s.focused == fieldBack
}

func (s *SettingsModel) ToConfig(cfg *config.Config) {
	cfg.MySQL.Host = s.inputs[fieldHost].Value()
	cfg.MySQL.User = s.inputs[fieldUser].Value()
	cfg.MySQL.Password = s.inputs[fieldPassword].Value()
	cfg.MySQL.Database = s.inputs[fieldDatabase].Value()
	cfg.SQLite.Path = s.inputs[fieldSQLitePath].Value()

	from := s.inputs[fieldSchemaFrom].Value()
	to := s.inputs[fieldSchemaTo].Value()
	if from != "" && to != "" {
		cfg.SchemaMapping = map[string]string{from: to}
	}

	port := 3306
	fmt.Sscanf(s.inputs[fieldPort].Value(), "%d", &port)
	cfg.MySQL.Port = port
}

func (s SettingsModel) Render() string {
	var sb strings.Builder

	sb.WriteString(styleTitle.Render("  ⚙ Settings  "))
	sb.WriteString("\n\n")

	labels := []string{
		"MySQL Host",
		"MySQL Port",
		"MySQL User",
		"MySQL Password",
		"MySQL Database",
		"SQLite Path",
		"Schema (binlog)",
		"Schema (target DB)",
	}

	// MySQL section
	sb.WriteString(styleMuted.Render("  ── MySQL Connection ──────────────────"))
	sb.WriteString("\n\n")

	for i := 0; i <= int(fieldDatabase); i++ {
		label := styleLabel.Render("  " + labels[i])
		var input string
		if settingsField(i) == s.focused {
			input = styleBoxActive.Render(s.inputs[i].View())
		} else {
			input = styleBox.Render(s.inputs[i].View())
		}
		sb.WriteString(fmt.Sprintf("%s %s\n", label, input))
	}

	sb.WriteString("\n")
	sb.WriteString(styleMuted.Render("  ── SQLite Index ──────────────────────"))
	sb.WriteString("\n\n")

	i := int(fieldSQLitePath)
	label := styleLabel.Render("  " + labels[i])
	var input string
	if s.focused == fieldSQLitePath {
		input = styleBoxActive.Render(s.inputs[i].View())
	} else {
		input = styleBox.Render(s.inputs[i].View())
	}
	sb.WriteString(fmt.Sprintf("%s %s\n", label, input))

	sb.WriteString("\n")
	sb.WriteString(styleMuted.Render("  ── Schema Mapping (binlog → target DB) ──"))
	sb.WriteString("\n\n")

	sb.WriteString(styleHelp.Render("  binlog schema name → DB schema yg akan di-restore"))
	sb.WriteString("\n")
	for _, idx := range []int{int(fieldSchemaFrom), int(fieldSchemaTo)} {
		lbl := styleLabel.Render("  " + labels[idx])
		var inp string
		if s.focused == settingsField(idx) {
			inp = styleBoxActive.Render(s.inputs[idx].View())
		} else {
			inp = styleBox.Render(s.inputs[idx].View())
		}
		sb.WriteString(fmt.Sprintf("%s %s\n", lbl, inp))
	}

	sb.WriteString("\n\n")

	// Tombol Save & Back
	saveBtn := "  [ Save ]"
	backBtn := "  [ Back ]"
	if s.focused == fieldSave {
		saveBtn = styleSuccess.Render("  [ Save ]")
	}
	if s.focused == fieldBack {
		backBtn = styleMuted.Render("  [ Back ]")
	}
	sb.WriteString(saveBtn + "   " + backBtn)

	if s.saved {
		sb.WriteString("\n\n")
		sb.WriteString(styleSuccess.Render("  ✓ Config saved!"))
	}
	if s.err != nil {
		sb.WriteString("\n\n")
		sb.WriteString(styleDanger.Render(fmt.Sprintf("  ✗ %v", s.err)))
	}

	sb.WriteString("\n\n")
	sb.WriteString(styleHelp.Render("  tab/↑↓ navigate   enter select   esc back"))

	return sb.String()
}

func firstKey(m map[string]string) string {
	for k := range m {
		return k
	}
	return ""
}

func firstVal(m map[string]string) string {
	for _, v := range m {
		return v
	}
	return ""
}