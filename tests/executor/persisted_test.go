package executor_test

import (
	"context"
	"testing"

	"binlog-explorer/executor"
	"binlog-explorer/operations"
	"binlog-explorer/store"
	"binlog-explorer/tests/fixtures"
)

func TestPersistedOperationCommitsAndRollsBackWholeSourceGroup(t *testing.T) {
	for _, fail := range []bool{false, true} {
		path, events := fixtures.TransactionIndex(t, "COMMIT")
		st, err := store.New(path)
		if err != nil {
			t.Fatal(err)
		}
		target, db := fixtureTarget(t)
		if fail {
			target.failAt = 2
		}
		options := executor.Options{Mapping: map[string]string{"s": "main"}}
		groups, err := operations.Prepare(st, len(events), func(i int) store.Event { return events[i] }, options)
		st.Close()
		if err != nil {
			t.Fatal(err)
		}
		report, err := executor.Execute(context.Background(), db, groups, options)
		var note int
		if queryErr := db.QueryRow("SELECT note FROM t WHERE code=1").Scan(&note); queryErr != nil {
			t.Fatal(queryErr)
		}
		if fail {
			if err == nil || note != 10 || report.Applied != 0 || report.RolledBack != 1 {
				t.Fatalf("persisted rollback: note=%d report=%+v err=%v", note, report, err)
			}
		} else {
			if err != nil || note != 30 || report.Applied != 2 || report.Committed != 1 {
				t.Fatalf("persisted commit: note=%d report=%+v err=%v", note, report, err)
			}
		}
	}
}
