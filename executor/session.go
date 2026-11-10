package executor

import (
	"context"
	"database/sql"
	"strings"
)

type sessionState struct {
	mode, zone, client, connection, collation string
	results                                   sql.NullString
	foreignKeys                               int
}

func saveSession(ctx context.Context, conn *sql.Conn) (sessionState, error) {
	var s sessionState
	err := conn.QueryRowContext(ctx, `SELECT @@SESSION.sql_mode, @@SESSION.time_zone, @@SESSION.foreign_key_checks, @@SESSION.character_set_client, @@SESSION.character_set_results, @@SESSION.character_set_connection, @@SESSION.collation_connection`).Scan(&s.mode, &s.zone, &s.foreignKeys, &s.client, &s.results, &s.connection, &s.collation)
	return s, err
}

func setupSession(ctx context.Context, conn *sql.Conn, s sessionState) error {
	modes := map[string]bool{}
	parts := strings.Split(s.mode, ",")
	for _, mode := range parts {
		modes[strings.ToUpper(strings.TrimSpace(mode))] = true
	}
	for _, mode := range []string{"STRICT_ALL_TABLES", "NO_AUTO_VALUE_ON_ZERO"} {
		if !modes[mode] {
			parts = append(parts, mode)
		}
	}
	mode := strings.Trim(strings.Join(parts, ","), ",")
	for _, setting := range []struct {
		query string
		args  []any
	}{
		{"SET SESSION sql_mode = ?", []any{mode}},
		{"SET SESSION time_zone = ?", []any{"+00:00"}},
		{"SET SESSION foreign_key_checks = ?", []any{1}},
		{"SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci", nil},
	} {
		if _, err := conn.ExecContext(ctx, setting.query, setting.args...); err != nil {
			return err
		}
	}
	return nil
}

func restoreSession(ctx context.Context, conn *sql.Conn, s sessionState) error {
	var results any
	if s.results.Valid {
		results = s.results.String
	}
	var first error
	for _, setting := range []struct {
		name  string
		value any
	}{
		{"sql_mode", s.mode}, {"time_zone", s.zone}, {"foreign_key_checks", s.foreignKeys},
		{"character_set_client", s.client}, {"character_set_results", results},
		{"character_set_connection", s.connection}, {"collation_connection", s.collation},
	} {
		if _, err := conn.ExecContext(ctx, "SET SESSION "+setting.name+" = ?", setting.value); err != nil && first == nil {
			first = err
		}
	}
	return first
}
