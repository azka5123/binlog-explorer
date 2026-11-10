package tui

import (
	"context"
	"database/sql"
	"fmt"

	"binlog-explorer/config"
	"binlog-explorer/executor"
	"binlog-explorer/operations"
	"binlog-explorer/store"
)

func prepareOperation(path string, count int, eventAt func(int) store.Event, opts executor.Options) ([]executor.Group, error) {
	st, err := store.New(path)
	if err != nil {
		return nil, err
	}
	defer st.Close()
	return operations.Prepare(st, count, eventAt, opts)
}
func trackedSelection(count int, eventAt func(int) store.Event) bool {
	for i := 0; i < count; i++ {
		if eventAt(i).TransactionID != "" {
			return true
		}
	}
	return false
}

func executeOperation(ctx context.Context, cfg config.Config, count int, eventAt func(int) store.Event, opts executor.Options, emit func(string)) (executor.Report, error) {
	groups, err := prepareOperation(cfg.SQLite.Path, count, eventAt, opts)
	if err != nil {
		return executor.Report{}, err
	}
	db, err := sql.Open("mysql", cfg.MySQL.DSN())
	if err != nil {
		return executor.Report{}, fmt.Errorf("cannot open mysql target")
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	opts.Progress = func(p executor.Progress) {
		if p.Status != "staged" {
			emit(fmt.Sprintf("  transaction %s: %s", p.TransactionID, p.Status))
		}
	}
	report, err := executor.Execute(ctx, db, groups, opts)
	emit(fmt.Sprintf("  Committed:%d applied rows:%d rolled back:%d unknown:%d session restored:%t", report.Committed, report.Applied, report.RolledBack, report.Unknown, report.SessionRestored))
	for _, g := range report.Groups {
		if g.Reason != "" {
			emit(fmt.Sprintf("  transaction %s event:%d reason:%s MySQL:%d matching_post_state:%t", g.TransactionID, g.FailedEventID, g.Reason, g.MySQLCode, g.MatchingPostState))
		}
	}
	return report, err
}
