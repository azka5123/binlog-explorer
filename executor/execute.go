// Package executor executes complete source groups on one target connection.
// Groups are prepared from persisted source transaction metadata (SQLite v3).
package executor

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"time"

	"binlog-explorer/metadata"
	"binlog-explorer/sqlgen"
	"binlog-explorer/store"
	"binlog-explorer/transactions"
	"github.com/go-sql-driver/mysql"
)

type Entry struct {
	Event   store.Event
	Ordinal int64
}

// EntryAt must read an immutable selection (e.g. a source SQLite read snapshot).
// No event/SQL array is copied or buffered by the executor.
type Group struct {
	Transaction transactions.Transaction
	Count       int
	EntryAt     func(int) (Entry, error)
	Partial     bool
}
type Options struct {
	Reverse                  bool
	ContinueOnError          bool
	AllowPartialTransactions bool
	Mapping                  map[string]string
	Progress                 func(Progress)
}
type Progress struct {
	TransactionID string
	EventID       int64
	Status        string
}
type GroupResult struct {
	TransactionID     string `json:"transaction_id"`
	Status            string `json:"status"`
	Selected          int    `json:"selected"`
	SourceRows        int64  `json:"source_rows"`
	Applied           int    `json:"applied"`
	Staged            int    `json:"staged"`
	Partial           bool   `json:"partial"`
	FailedEventID     int64  `json:"failed_event_id,omitempty"`
	Reason            string `json:"reason,omitempty"`
	MySQLCode         uint16 `json:"mysql_code,omitempty"`
	MatchingPostState bool   `json:"matching_post_state,omitempty"`
}
type Report struct {
	Groups          []GroupResult `json:"groups"`
	Applied         int           `json:"applied"`
	Committed       int           `json:"committed"`
	RolledBack      int           `json:"rolled_back"`
	Unknown         int           `json:"unknown"`
	SessionRestored bool          `json:"session_restored"`
}

// Failure deliberately excludes raw DB errors: duplicate messages can include
// key values and credentials/data must not leak into user-facing reports.
type Failure struct {
	Phase, TransactionID, Reason string
	EventID                      int64
	MySQLCode                    uint16
	cause                        error
}

func (f *Failure) Error() string {
	return fmt.Sprintf("%s: %s (transaction %s, event %d, MySQL code %d)", f.Phase, f.Reason, f.TransactionID, f.EventID, f.MySQLCode)
}
func (f *Failure) Unwrap() error { return f.cause }
func fail(phase, reason, id string, event int64, err error) *Failure {
	f := &Failure{Phase: phase, Reason: reason, TransactionID: id, EventID: event}
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) {
		f.MySQLCode = mysqlErr.Number
		if phase == "statement" && mysqlErr.Number == 1062 {
			f.Reason = "duplicate"
		}
	}
	if errors.Is(err, context.Canceled) {
		f.Reason = "canceled"
		f.cause = context.Canceled
	} else if errors.Is(err, context.DeadlineExceeded) {
		f.Reason = "deadline"
		f.cause = context.DeadlineExceeded
	}
	return f
}

func entry(g Group, i int) (Entry, error) {
	e, err := g.EntryAt(i)
	if err != nil {
		return Entry{}, fmt.Errorf("cannot read selected source event")
	}
	if e.Event.ID <= 0 || e.Event.SourceID != g.Transaction.SourceID || e.Ordinal < 0 || e.Ordinal >= g.Transaction.RowCount {
		return Entry{}, fmt.Errorf("event identity/ordinal differs from source transaction")
	}
	p := transactions.Position{File: e.Event.File, Pos: e.Event.EventStartPos}
	start, err := transactions.Compare(g.Transaction.Start, p)
	if err != nil || start > 0 || g.Transaction.End == nil {
		return Entry{}, fmt.Errorf("event lies outside source transaction")
	}
	end, err := transactions.Compare(p, *g.Transaction.End)
	if err != nil || end >= 0 {
		return Entry{}, fmt.Errorf("event lies outside source transaction")
	}
	return e, nil
}

// Validate checks source boundaries and selection without connecting to target.
func Validate(ctx context.Context, groups []Group, opts Options) error {
	for i, g := range groups {
		if err := g.Transaction.Validate(); err != nil {
			return err
		}
		if g.Transaction.Status != transactions.Committed || !g.Transaction.BeginKnown || g.Transaction.Unsupported != "" {
			return fmt.Errorf("source transaction %s is not complete/committed/supported", g.Transaction.ID)
		}
		if g.Count < 1 || g.EntryAt == nil || int64(g.Count) > g.Transaction.RowCount {
			return fmt.Errorf("invalid selected transaction row count")
		}
		partial := int64(g.Count) != g.Transaction.RowCount
		if g.Partial != partial || (partial && !opts.AllowPartialTransactions) {
			return fmt.Errorf("filter cuts transaction %s; explicit partial-transaction choice is required", g.Transaction.ID)
		}
		if i > 0 {
			previous := groups[i-1].Transaction
			n, err := transactions.Compare(previous.Start, g.Transaction.Start)
			if err != nil || n >= 0 || previous.SourceID != g.Transaction.SourceID {
				return fmt.Errorf("source transactions must be unique and ordered within one stream")
			}
		}
		previous := int64(-1)
		for j := 0; j < g.Count; j++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			e, err := entry(g, j)
			if err != nil {
				return err
			}
			if e.Ordinal <= previous || (!partial && e.Ordinal != int64(j)) {
				return fmt.Errorf("transaction selection has missing/duplicate/unordered ordinals")
			}
			previous = e.Ordinal
		}
	}
	return nil
}

type tableKey struct{ schema, table string }

func targetKey(e store.Event, mapping map[string]string) tableKey {
	s := e.SchemaName
	if mapped := mapping[s]; mapped != "" {
		s = mapped
	}
	return tableKey{s, e.TableName}
}

func preflight(ctx context.Context, conn *sql.Conn, groups []Group, opts Options) error {
	cache := map[tableKey][]metadata.Column{}
	for _, g := range groups {
		for i := 0; i < g.Count; i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			e, err := entry(g, i)
			if err != nil {
				return err
			}
			key := targetKey(e.Event, opts.Mapping)
			cols := cache[key]
			if cols == nil {
				cols, err = metadata.LoadContext(ctx, conn, key.schema, key.table)
				if err != nil {
					return fail("preflight", "target_metadata", g.Transaction.ID, e.Event.ID, err)
				}
				var engine sql.NullString
				if err := conn.QueryRowContext(ctx, "SELECT ENGINE FROM information_schema.tables WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?", key.schema, key.table).Scan(&engine); err != nil {
					return fail("preflight", "target_engine", g.Transaction.ID, e.Event.ID, err)
				}
				if !engine.Valid || !strings.EqualFold(engine.String, "InnoDB") {
					return fail("preflight", "atomic execution requires target InnoDB", g.Transaction.ID, e.Event.ID, nil)
				}
				if len(cache) >= 256 {
					cache = map[tableKey][]metadata.Column{}
				}
				cache[key] = cols
			}
			if err := sqlgen.CheckTarget(e.Event, cols); err != nil {
				return fail("preflight", "target_definition", g.Transaction.ID, e.Event.ID, err)
			}
			if _, err := statement(e.Event, opts); err != nil {
				return fail("preflight", "SQL_generation", g.Transaction.ID, e.Event.ID, err)
			}
		}
	}
	return nil
}

func statement(e store.Event, opts Options) (string, error) {
	if opts.Reverse {
		return sqlgen.RestoreStrict(e, opts.Mapping)
	}
	return sqlgen.RecoverStrict(e, opts.Mapping)
}

func Execute(ctx context.Context, db *sql.DB, groups []Group, opts Options) (report Report, retErr error) {
	if err := Validate(ctx, groups, opts); err != nil {
		return report, err
	}
	if len(groups) == 0 {
		return report, nil
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return report, fail("connect", "target_connection", "", 0, err)
	}
	defer conn.Close()
	if err := preflight(ctx, conn, groups, opts); err != nil {
		return report, err
	}
	session, err := saveSession(ctx, conn)
	if err != nil {
		return report, fail("session", "read_session", "", 0, err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := restoreSession(cleanup, conn, session); err != nil {
			// Do not return a connection with altered settings to the pool.
			conn.Raw(func(any) error { return driver.ErrBadConn })
			if retErr == nil {
				retErr = fail("session", "restore_failed_connection_discarded", "", 0, err)
			} else {
				retErr = fmt.Errorf("%w; session restore failed and connection was discarded", retErr)
			}
		} else {
			report.SessionRestored = true
			if report.Unknown > 0 {
				conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		}
	}()
	if err := setupSession(ctx, conn, session); err != nil {
		return report, fail("session", "setup_session", "", 0, err)
	}
	for n := 0; n < len(groups); n++ {
		i := n
		if opts.Reverse {
			i = len(groups) - 1 - n
		}
		g := groups[i]
		result, err := executeGroup(ctx, conn, g, opts)
		report.Groups = append(report.Groups, result)
		switch result.Status {
		case "committed":
			report.Committed++
			report.Applied += result.Applied
		case "rolled_back":
			report.RolledBack++
		case "unknown":
			report.Unknown++
		}
		if opts.Progress != nil {
			opts.Progress(Progress{g.Transaction.ID, result.FailedEventID, result.Status})
		}
		if err != nil {
			// Unknown outcomes and canceled work never advance to the next group.
			if result.Status != "rolled_back" || !opts.ContinueOnError || ctx.Err() != nil {
				return report, err
			}
			if retErr == nil {
				retErr = err
			}
		}
	}
	return report, retErr
}

func executeGroup(ctx context.Context, conn *sql.Conn, g Group, opts Options) (GroupResult, error) {
	r := GroupResult{TransactionID: g.Transaction.ID, Selected: g.Count, SourceRows: g.Transaction.RowCount, Partial: g.Partial, Status: "not_run"}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		failure := fail("begin", "begin_failed", g.Transaction.ID, 0, err)
		r.Reason, r.MySQLCode = failure.Reason, failure.MySQLCode
		return r, failure
	}
	defer tx.Rollback()
	var failed store.Event
	var failure *Failure
	for n := 0; n < g.Count; n++ {
		i := n
		if opts.Reverse {
			i = g.Count - 1 - n
		}
		e, err := entry(g, i)
		if err != nil {
			failure = fail("selection", "source_read_failed", g.Transaction.ID, 0, err)
			break
		}
		failed = e.Event
		query, err := statement(e.Event, opts)
		if err != nil {
			failure = fail("statement", "SQL_generation", g.Transaction.ID, e.Event.ID, err)
			break
		}
		result, err := tx.ExecContext(ctx, query)
		if err != nil {
			failure = fail("statement", "target_error", g.Transaction.ID, e.Event.ID, err)
			break
		}
		var warnings int64
		if err := tx.QueryRowContext(ctx, "SHOW COUNT(*) WARNINGS").Scan(&warnings); err != nil {
			failure = fail("statement", "warning_check_failed", g.Transaction.ID, e.Event.ID, err)
			break
		}
		if warnings != 0 {
			failure = fail("statement", "warning", g.Transaction.ID, e.Event.ID, nil)
			break
		}
		affected, err := result.RowsAffected()
		if err != nil {
			failure = fail("statement", "affected_check_failed", g.Transaction.ID, e.Event.ID, err)
			break
		}
		if affected != 1 {
			reason := "unexpected_affected_count"
			if affected == 0 {
				reason = "no_rows"
			}
			failure = fail("statement", reason, g.Transaction.ID, e.Event.ID, nil)
			break
		}
		r.Staged++
		if opts.Progress != nil {
			opts.Progress(Progress{g.Transaction.ID, e.Event.ID, "staged"})
		}
	}
	if failure != nil {
		r.FailedEventID, r.Reason, r.MySQLCode = failure.EventID, failure.Reason, failure.MySQLCode
		if err := tx.Rollback(); err != nil {
			r.Status = "unknown"
			outcome := fail("rollback", "rollback_outcome_unknown", g.Transaction.ID, failure.EventID, err)
			r.Reason, r.MySQLCode = outcome.Reason, outcome.MySQLCode
			return r, outcome
		}
		r.Status = "rolled_back"
		if ctx.Err() == nil && (failure.Reason == "duplicate" || failure.Reason == "no_rows") {
			r.MatchingPostState = matchingPostState(ctx, conn, failed, opts)
		}
		return r, failure
	}
	if err := tx.Commit(); err != nil {
		r.Status = "unknown"
		r.Reason = "commit_outcome_unknown"
		outcome := fail("commit", r.Reason, g.Transaction.ID, 0, err)
		r.MySQLCode = outcome.MySQLCode
		return r, outcome
	}
	r.Status, r.Applied = "committed", r.Staged
	return r, nil
}

func matchingPostState(ctx context.Context, conn *sql.Conn, e store.Event, opts Options) bool {
	key := targetKey(e, opts.Mapping)
	cols, err := metadata.LoadContext(ctx, conn, key.schema, key.table)
	if err != nil {
		return false
	}
	query, present, err := sqlgen.StateProbe(e, cols, opts.Mapping, opts.Reverse)
	if err != nil || query == "" {
		return false
	}
	var one int
	err = conn.QueryRowContext(ctx, query).Scan(&one)
	if present {
		return err == nil && one == 1
	}
	return errors.Is(err, sql.ErrNoRows)
}
