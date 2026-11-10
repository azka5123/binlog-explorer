// Package operations shares persisted planning and SQL export between CLI/TUI.
package operations

import (
	"context"
	"fmt"
	"io"

	"binlog-explorer/executor"
	"binlog-explorer/sqlgen"
	"binlog-explorer/store"
)

func Prepare(st *store.Store, count int, eventAt func(int) store.Event, opts executor.Options) ([]executor.Group, error) {
	return PrepareContext(context.Background(), st, count, eventAt, opts)
}

func PrepareContext(ctx context.Context, st *store.Store, count int, eventAt func(int) store.Event, opts executor.Options) ([]executor.Group, error) {
	plan, err := st.PlanOperationContext(ctx, count, eventAt, opts.AllowPartialTransactions)
	if err != nil {
		return nil, err
	}
	groups := make([]executor.Group, 0, len(plan))
	for _, p := range plan {
		indexes := p.Indexes
		groups = append(groups, executor.Group{Transaction: p.Transaction, Count: len(indexes), Partial: p.Partial, EntryAt: func(i int) (executor.Entry, error) {
			if i < 0 || i >= len(indexes) {
				return executor.Entry{}, fmt.Errorf("invalid entry index")
			}
			e := eventAt(indexes[i])
			return executor.Entry{Event: e, Ordinal: e.TransactionOrdinal}, nil
		}})
	}
	if err := executor.Validate(ctx, groups, opts); err != nil {
		return nil, err
	}
	// Generate every statement before the first output or target connection.
	for _, g := range groups {
		for i := 0; i < g.Count; i++ {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			e, err := g.EntryAt(i)
			if err != nil {
				return nil, err
			}
			if _, err := SQL(e.Event, opts); err != nil {
				return nil, fmt.Errorf("event %d SQL: %w", e.Event.ID, err)
			}
		}
	}
	return groups, nil
}

func SQL(e store.Event, opts executor.Options) (string, error) {
	if opts.Reverse {
		return sqlgen.RestoreStrict(e, opts.Mapping)
	}
	return sqlgen.RecoverStrict(e, opts.Mapping)
}

// WriteSQL includes explicit source groups and restores original session state.
// The external SQL client controls stopping on statement errors/warnings.
func WriteSQL(w io.Writer, groups []executor.Group, opts executor.Options) error {
	if err := executor.Validate(context.Background(), groups, opts); err != nil {
		return err
	}
	for _, g := range groups {
		for i := 0; i < g.Count; i++ {
			e, err := g.EntryAt(i)
			if err != nil {
				return err
			}
			if _, err := SQL(e.Event, opts); err != nil {
				return err
			}
		}
	}
	write := func(s string) error { _, err := io.WriteString(w, s); return err }
	if err := write(`-- Transaction export. Verify target InnoDB/schema before running.
-- External client must stop on errors; warnings/affected counts are checked by application execute only.
SET @bex_sql_mode=@@SESSION.sql_mode, @bex_time_zone=@@SESSION.time_zone, @bex_fk=@@SESSION.foreign_key_checks,
    @bex_client=@@SESSION.character_set_client, @bex_results=@@SESSION.character_set_results,
    @bex_connection=@@SESSION.character_set_connection, @bex_collation=@@SESSION.collation_connection;
SET SESSION sql_mode=CONCAT_WS(',',NULLIF(@bex_sql_mode,''),'STRICT_ALL_TABLES','NO_AUTO_VALUE_ON_ZERO');
SET SESSION time_zone='+00:00';
SET SESSION foreign_key_checks=1;
SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;

`); err != nil {
		return err
	}
	for n := 0; n < len(groups); n++ {
		j := n
		if opts.Reverse {
			j = len(groups) - 1 - n
		}
		g := groups[j]
		if err := write(fmt.Sprintf("-- transaction:%s source:%s selected:%d/%d partial:%t\nSTART TRANSACTION;\n", g.Transaction.ID, safeComment(g.Transaction.SourceID), g.Count, g.Transaction.RowCount, g.Partial)); err != nil {
			return err
		}
		for n := 0; n < g.Count; n++ {
			i := n
			if opts.Reverse {
				i = g.Count - 1 - n
			}
			entry, err := g.EntryAt(i)
			if err != nil {
				return err
			}
			statement, err := SQL(entry.Event, opts)
			if err != nil {
				return err
			}
			schema := entry.Event.SchemaName
			if target := opts.Mapping[schema]; target != "" {
				schema = target
			}
			if err := write(fmt.Sprintf("-- event:%d ordinal:%d source:%s.%s target:%s.%s\n%s;\n", entry.Event.ID, entry.Ordinal, safeComment(entry.Event.SchemaName), safeComment(entry.Event.TableName), safeComment(schema), safeComment(entry.Event.TableName), statement)); err != nil {
				return err
			}
		}
		if err := write("COMMIT;\n\n"); err != nil {
			return err
		}
	}
	return write(`SET SESSION sql_mode=@bex_sql_mode, time_zone=@bex_time_zone, foreign_key_checks=@bex_fk,
    character_set_client=@bex_client, character_set_results=@bex_results,
    character_set_connection=@bex_connection, collation_connection=@bex_collation;
`)
}

func safeComment(s string) string {
	// MySQL identifiers/source labels may contain newline/control bytes. Keep
	// comments on one physical line so labels cannot inject export statements.
	out := make([]rune, 0, len(s))
	for _, r := range s {
		if r < ' ' || r == 127 {
			out = append(out, ' ')
		} else {
			out = append(out, r)
		}
	}
	return string(out)
}
