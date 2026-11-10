package executor_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"binlog-explorer/executor"
	"binlog-explorer/rowdata"
	"binlog-explorer/store"
	"binlog-explorer/transactions"
	"github.com/go-mysql-org/go-mysql/replication"
)

func image(code, note string) string {
	raw, _ := rowdata.Encode(rowdata.Row{"code": {Type: "integer", Value: code}, "note": {Type: "integer", Value: note}})
	return raw
}
func update(id int64, before, after string) store.Event {
	return store.Event{ID: id, SourceID: "source", File: "binlog.000001", EventStartPos: 23, SchemaName: "source", TableName: "t", Action: "UPDATE", BeforeJSON: image("1", before), AfterJSON: image("1", after), RowEncodingVersion: 2}
}
func inserted(id int64, code, note string) store.Event {
	return store.Event{ID: id, SourceID: "source", File: "binlog.000001", EventStartPos: 23, SchemaName: "source", TableName: "t", Action: "INSERT", AfterJSON: image(code, note), RowEncodingVersion: 2}
}
func group(t *testing.T, start int64, events ...store.Event) executor.Group {
	t.Helper()
	tr, err := transactions.New("source")
	if err != nil {
		t.Fatal(err)
	}
	for i, value := range []replication.Event{&replication.QueryEvent{Query: []byte("BEGIN")}, &replication.RowsEvent{}, &replication.XIDEvent{XID: 1}} {
		kind := replication.QUERY_EVENT
		count := int64(0)
		if i == 1 {
			kind = replication.WRITE_ROWS_EVENTv2
			count = int64(len(events))
		}
		if i == 2 {
			kind = replication.XID_EVENT
		}
		out, err := tr.Feed(transactions.Position{File: "binlog.000001", Pos: start + int64(i*19)}, &replication.BinlogEvent{Header: &replication.EventHeader{EventType: kind, EventSize: 19}, Event: value}, count)
		if err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			return executor.Group{Transaction: out.Closed[0], Count: len(events), EntryAt: func(j int) (executor.Entry, error) {
				e := events[j]
				e.EventStartPos = start + 19
				return executor.Entry{Event: e, Ordinal: int64(j)}, nil
			}}
		}
	}
	panic("unreachable")
}
func opts() executor.Options { return executor.Options{Mapping: map[string]string{"source": "main"}} }
func assertRestored(t *testing.T, target *target) {
	t.Helper()
	target.mu.Lock()
	defer target.mu.Unlock()
	if target.opens != 1 || !reflect.DeepEqual(target.connections[0].session, original()) {
		t.Fatalf("session drift/connections: %d %v", target.opens, target.connections[0].session)
	}
}

func TestGroupCommitsAndUndoReversesTransactionsAndRowsOnSameConnection(t *testing.T) {
	target, db := fixtureTarget(t)
	groups := []executor.Group{group(t, 4, update(1, "10", "20")), group(t, 100, update(2, "20", "25"), update(3, "25", "30"))}
	options := opts()
	options.Progress = func(p executor.Progress) {
		if p.Status == "staged" {
			target.mu.Lock()
			defer target.mu.Unlock()
			s := target.connections[0].session
			if !strings.Contains(s["sql_mode"].(string), "STRICT_ALL_TABLES") || !strings.Contains(s["sql_mode"].(string), "NO_AUTO_VALUE_ON_ZERO") || s["foreign_key_checks"] != int64(1) || s["time_zone"] != "+00:00" {
				t.Fatal("settings do not apply on executing connection")
			}
		}
	}
	r, err := executor.Execute(context.Background(), db, groups, options)
	if err != nil || r.Applied != 3 || r.Committed != 2 || !r.SessionRestored {
		t.Fatalf("replay: %+v %v", r, err)
	}
	var note int
	if err := db.QueryRow("SELECT note FROM t WHERE code=1").Scan(&note); err != nil || note != 30 {
		t.Fatal("replay differs")
	}
	options = opts()
	options.Reverse = true
	order := []int64{}
	options.Progress = func(p executor.Progress) {
		if p.Status == "staged" {
			order = append(order, p.EventID)
		}
	}
	r, err = executor.Execute(context.Background(), db, groups, options)
	if err != nil || r.Applied != 3 || !reflect.DeepEqual(order, []int64{3, 2, 1}) {
		t.Fatalf("undo order: %v %v", order, err)
	}
	if err := db.QueryRow("SELECT note FROM t WHERE code=1").Scan(&note); err != nil || note != 10 {
		t.Fatal("undo differs")
	}
	assertRestored(t, target)
}

func TestMidGroupErrorWarningAndAffectedReadRollBackEveryStagedRow(t *testing.T) {
	for _, kind := range []string{"error", "warning", "affected-read"} {
		t.Run(kind, func(t *testing.T) {
			target, db := fixtureTarget(t)
			switch kind {
			case "error":
				target.failAt = 2
			case "warning":
				target.warningAt = 2
			case "affected-read":
				target.affectedErrorAt = 2
			}
			r, err := executor.Execute(context.Background(), db, []executor.Group{group(t, 4, update(1, "10", "11"), update(2, "11", "12"))}, opts())
			if err == nil || r.RolledBack != 1 || r.Applied != 0 || r.Groups[0].Staged != 1 || strings.Contains(err.Error(), "never-log") {
				t.Fatalf("rollback/report: %+v %v", r, err)
			}
			var note int
			if err := db.QueryRow("SELECT note FROM t WHERE code=1").Scan(&note); err != nil || note != 10 {
				t.Fatal("partial changes escaped rollback")
			}
			raw, _ := json.Marshal(r)
			if strings.Contains(string(raw), "never-log") {
				t.Fatal("raw target error leaked")
			}
			assertRestored(t, target)
		})
	}
}

func TestDuplicateAndNoRowsObservePostStateWithoutClaimingWholeGroupApplied(t *testing.T) {
	for _, kind := range []string{"duplicate", "no_rows"} {
		t.Run(kind, func(t *testing.T) {
			target, db := fixtureTarget(t)
			second := inserted(2, "1", "10")
			if kind == "no_rows" {
				second = update(2, "99", "10")
			}
			r, err := executor.Execute(context.Background(), db, []executor.Group{group(t, 4, inserted(1, "2", "20"), second)}, opts())
			if err == nil || r.Applied != 0 || r.RolledBack != 1 || !r.Groups[0].MatchingPostState || r.Groups[0].Reason != kind {
				t.Fatalf("post-state classification: %+v %v", r, err)
			}
			var count int
			if err := db.QueryRow("SELECT count(*) FROM t WHERE code=2").Scan(&count); err != nil || count != 0 {
				t.Fatal("partially matching group escaped rollback")
			}
			assertRestored(t, target)
		})
	}
}

func TestContinueStartsNextGroupOnlyAfterRollback(t *testing.T) {
	target, db := fixtureTarget(t)
	target.failAt = 2
	options := opts()
	options.ContinueOnError = true
	r, err := executor.Execute(context.Background(), db, []executor.Group{group(t, 4, update(1, "10", "11"), update(2, "11", "12")), group(t, 100, update(3, "10", "30"))}, options)
	if err == nil || r.RolledBack != 1 || r.Committed != 1 || r.Applied != 1 {
		t.Fatalf("continue result: %+v %v", r, err)
	}
	var note int
	if err := db.QueryRow("SELECT note FROM t WHERE code=1").Scan(&note); err != nil || note != 30 {
		t.Fatal("next transaction did not observe rollback")
	}
	assertRestored(t, target)
}

func TestForeignKeyChecksStayActiveAndFailureRollsBackEarlierRow(t *testing.T) {
	target, db := fixtureTarget(t)
	child := inserted(2, "999", "10")
	child.TableName = "child"
	r, err := executor.Execute(context.Background(), db, []executor.Group{group(t, 4, update(1, "10", "11"), child)}, opts())
	if err == nil || r.Applied != 0 || r.RolledBack != 1 || r.Groups[0].MySQLCode != 1452 {
		t.Fatalf("FK failure not atomic: %+v %v", r, err)
	}
	var note int
	if err := db.QueryRow("SELECT note FROM t WHERE code=1").Scan(&note); err != nil || note != 10 {
		t.Fatal("FK failure committed earlier changes")
	}
	assertRestored(t, target)
}

func TestCommitAndRollbackUnknownAlwaysStopEvenWithContinue(t *testing.T) {
	for _, kind := range []string{"commit", "rollback"} {
		t.Run(kind, func(t *testing.T) {
			target, db := fixtureTarget(t)
			if kind == "commit" {
				target.commitError = true
			} else {
				target.rollbackError = true
				target.failAt = 2
			}
			options := opts()
			options.ContinueOnError = true
			r, err := executor.Execute(context.Background(), db, []executor.Group{group(t, 4, update(1, "10", "11"), update(2, "11", "12")), group(t, 100, update(3, "10", "30"))}, options)
			if err == nil || r.Unknown != 1 || r.Applied != 0 || len(r.Groups) != 1 || strings.Contains(err.Error(), "never-log") {
				t.Fatalf("unknown result incorrectly continued: %+v %v", r, err)
			}
		})
	}
}

func TestPartialIncompleteAndNonTransactionalTargetsFailBeforeDML(t *testing.T) {
	for _, kind := range []string{"partial", "incomplete", "engine"} {
		t.Run(kind, func(t *testing.T) {
			target, db := fixtureTarget(t)
			g := group(t, 4, update(1, "10", "11"), update(2, "11", "12"))
			if kind == "partial" {
				g.Count = 1
				g.Partial = true
			}
			if kind == "incomplete" {
				g.Transaction.Status = transactions.Open
				g.Transaction.End = nil
			}
			if kind == "engine" {
				target.engine = "MyISAM"
			}
			if _, err := executor.Execute(context.Background(), db, []executor.Group{g}, opts()); err == nil {
				t.Fatal("unsafe plan accepted")
			}
			if target.dml != 0 {
				t.Fatal("unsafe plan changed target")
			}
		})
	}
	target, db := fixtureTarget(t)
	g := group(t, 4, update(1, "10", "11"), update(2, "11", "12"))
	g.Count = 1
	g.Partial = true
	options := opts()
	options.AllowPartialTransactions = true
	r, err := executor.Execute(context.Background(), db, []executor.Group{g}, options)
	if err != nil || r.Applied != 1 || !r.Groups[0].Partial {
		t.Fatalf("explicit partial not reported: %+v %v", r, err)
	}
	assertRestored(t, target)
}

func TestCanceledGroupAndFailedSessionRestoreNeverLeakChangesOrSettings(t *testing.T) {
	target, db := fixtureTarget(t)
	ctx, cancel := context.WithCancel(context.Background())
	options := opts()
	options.Progress = func(p executor.Progress) {
		if p.Status == "staged" {
			cancel()
		}
	}
	r, err := executor.Execute(ctx, db, []executor.Group{group(t, 4, update(1, "10", "11"), update(2, "11", "12"))}, options)
	if err == nil || r.Applied != 0 || (r.RolledBack == 0 && r.Unknown == 0) {
		t.Fatalf("cancel result: %+v %v", r, err)
	}
	var note int
	if err := db.QueryRow("SELECT note FROM t WHERE code=1").Scan(&note); err != nil || note != 10 {
		t.Fatal("cancel committed partial work")
	}
	assertRestored(t, target)
	ctx, cancel = context.WithCancel(context.Background())
	cancel()
	if _, err := executor.Execute(ctx, db, []executor.Group{group(t, 4, update(1, "10", "11"))}, opts()); !errors.Is(err, context.Canceled) {
		t.Fatal("cancel cause lost")
	}
	target, db = fixtureTarget(t)
	target.restoreError = true
	r, err = executor.Execute(context.Background(), db, []executor.Group{group(t, 4, update(1, "10", "11"))}, opts())
	if err == nil || r.SessionRestored || r.Applied != 1 || target.closes != 1 {
		t.Fatalf("altered connection returned to pool: %+v %v", r, err)
	}
}
