package cmd

import (
	"bufio"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"binlog-explorer/executor"
	"binlog-explorer/operations"
	"binlog-explorer/store"
	"github.com/spf13/cobra"
)

var flagAllowPartial, flagContinue bool
var flagReport string

func operationFlags(c *cobra.Command) {
	c.Flags().BoolVar(&flagAllowPartial, "allow-partial-transactions", false, "Explicitly allow subsets of complete committed source transactions")
	c.Flags().BoolVar(&flagContinue, "continue-on-error", false, "Continue to next transaction only after confirmed rollback")
	c.Flags().StringVar(&flagReport, "report", "", "Save structured execution report to JSON")
}
func operationOptions(reverse bool) executor.Options {
	return executor.Options{Reverse: reverse, Mapping: cfg.SchemaMapping, AllowPartialTransactions: flagAllowPartial, ContinueOnError: flagContinue}
}

func hasTransactions(events []store.Event) bool {
	for _, e := range events {
		if e.TransactionID != "" {
			return true
		}
	}
	return false
}

func executeGroups(cmd *cobra.Command, groups []executor.Group, opts executor.Options) error {
	var out *os.File
	if flagReport != "" {
		var err error
		out, err = os.OpenFile(flagReport, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
		if err != nil {
			return fmt.Errorf("open report: %w", err)
		}
		defer out.Close()
	}
	db, err := sql.Open("mysql", getDSN())
	if err != nil {
		return fmt.Errorf("cannot open mysql target")
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	opts.Progress = func(p executor.Progress) {
		if p.Status != "staged" {
			fmt.Fprintf(cmd.OutOrStdout(), "transaction %s: %s\n", p.TransactionID, p.Status)
		}
	}
	report, execErr := executor.Execute(cmd.Context(), db, groups, opts)
	fmt.Fprintf(cmd.OutOrStdout(), "Committed transactions: %d; applied rows: %d; rolled back: %d; unknown: %d; session restored: %t\n", report.Committed, report.Applied, report.RolledBack, report.Unknown, report.SessionRestored)
	for _, g := range report.Groups {
		if g.Reason != "" {
			fmt.Fprintf(cmd.OutOrStdout(), "transaction %s event:%d reason:%s MySQL:%d matching_post_state:%t\n", g.TransactionID, g.FailedEventID, g.Reason, g.MySQLCode, g.MatchingPostState)
		}
	}

	if out != nil {
		// Stream per-event outcomes after the group report, without copying rows.
		if _, err := out.WriteString("{\"summary\":"); err != nil {
			return err
		}
		enc := json.NewEncoder(out)
		if err := enc.Encode(report); err != nil {
			return err
		}
		if _, err := out.WriteString(",\"events\":["); err != nil {
			return err
		}
		first := true
		if err := executor.VisitResults(groups, report, opts.Reverse, func(r executor.EventResult) error {
			if !first {
				if _, err := out.WriteString(","); err != nil {
					return err
				}
			}
			first = false
			return enc.Encode(r)
		}); err != nil {
			return fmt.Errorf("execution result %v; write report: %w", execErr, err)
		}
		if _, err := out.WriteString("]}\n"); err != nil {
			return err
		}
	}

	return execErr
}

func saveGroups(path string, groups []executor.Group, opts executor.Options) error {
	out, err := os.Create(path)
	if err != nil {
		return err
	}
	err = operations.WriteSQL(out, groups, opts)
	closeErr := out.Close()
	if err != nil {
		return err
	}
	return closeErr
}

func runTransactionRestore(cmd *cobra.Command, st *store.Store, events []store.Event) error {
	opts := operationOptions(true)
	groups, err := operations.Prepare(st, len(events), func(i int) store.Event { return events[i] }, opts)
	if err != nil {
		return err
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Source: %s; transactions: %d; selected rows: %d\n", events[0].SourceID, len(groups), len(events))
	if flagOutput != "" {
		if err := saveGroups(flagOutput, groups, opts); err != nil {
			return err
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Saved transaction SQL to %s\n", flagOutput)
		return nil
	}
	if err := operations.WriteSQL(cmd.OutOrStdout(), groups, opts); err != nil {
		return err
	}
	if flagDryRun {
		fmt.Fprintln(cmd.OutOrStdout(), "[dry-run] Use --dry-run=false to execute")
		return nil
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Execute %d source transactions? [y/N]: ", len(groups))
	answer, _ := bufio.NewReader(os.Stdin).ReadString('\n')
	if strings.ToLower(strings.TrimSpace(answer)) != "y" {
		fmt.Fprintln(cmd.OutOrStdout(), "Cancelled")
		return nil
	}
	return executeGroups(cmd, groups, opts)
}

func runTransactionRecover(cmd *cobra.Command, st *store.Store, events []store.Event) error {
	opts := operationOptions(false)
	groups, err := operations.Prepare(st, len(events), func(i int) store.Event { return events[i] }, opts)
	if err != nil {
		return err
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Source: %s; transactions: %d; selected rows: %d\n", events[0].SourceID, len(groups), len(events))
	for _, g := range groups {
		fmt.Fprintf(cmd.OutOrStdout(), "transaction %s selected:%d/%d partial:%t\n", g.Transaction.ID, g.Count, g.Transaction.RowCount, g.Partial)
	}
	if flagRecoverExecute {
		return executeGroups(cmd, groups, opts)
	}
	if flagRecoverOutput != "" {
		if err := saveGroups(flagRecoverOutput, groups, opts); err != nil {
			return err
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Saved transaction SQL to %s\n", flagRecoverOutput)
		return nil
	}
	if err := operations.WriteSQL(cmd.OutOrStdout(), groups, opts); err != nil {
		return err
	}
	fmt.Fprint(cmd.OutOrStdout(), "[1] Execute  [2] Save SQL  [3] Cancel: ")
	var choice string
	fmt.Scanln(&choice)
	switch strings.TrimSpace(choice) {
	case "1":
		return executeGroups(cmd, groups, opts)
	case "2":
		fmt.Print("Output file (default: recovery.sql): ")
		fmt.Scanln(&flagRecoverOutput)
		if strings.TrimSpace(flagRecoverOutput) == "" {
			flagRecoverOutput = "recovery.sql"
		}
		return saveGroups(flagRecoverOutput, groups, opts)
	default:
		fmt.Fprintln(cmd.OutOrStdout(), "Cancelled")
		return nil
	}
}
