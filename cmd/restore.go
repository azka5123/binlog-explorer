package cmd

import (
	"bufio"
	"fmt"
	"os"
	"strings"

	"binlog-explorer/sqlgen"
	"binlog-explorer/store"
	_ "github.com/go-sql-driver/mysql"
	"github.com/spf13/cobra"
)

var restoreCmd = &cobra.Command{
	Use:   "restore",
	Short: "Generate and optionally execute SQL to restore events",
	RunE:  runRestore,
}

var (
	flagDryRun  bool
	flagEventID int64
	flagOutput  string
)

func init() {
	restoreCmd.Flags().BoolVar(&flagDryRun, "dry-run", true, "Preview SQL without executing (default: true)")
	restoreCmd.Flags().StringVar(&flagSchema, "schema", "", "Filter by schema")
	restoreCmd.Flags().StringVar(&flagTable, "table", "", "Filter by table")
	restoreCmd.Flags().StringVar(&flagAction, "action", "", "Filter by action: INSERT|UPDATE|DELETE")
	restoreCmd.Flags().StringVar(&flagFrom, "from", "", "From timestamp")
	restoreCmd.Flags().StringVar(&flagTo, "to", "", "To timestamp")
	restoreCmd.Flags().Int64Var(&flagEventID, "event-id", 0, "Restore single event by ID")
	restoreCmd.Flags().StringVar(&flagOutput, "output", "", "Save SQL to file instead of printing")
	operationFlags(restoreCmd)
	rootCmd.AddCommand(restoreCmd)
}

func runRestore(cmd *cobra.Command, args []string) error {
	st, err := store.New(getIndex())
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer st.Close()

	var events []store.Event

	if flagEventID > 0 {
		events, err = st.QueryOperationEvents(store.Filter{EventID: flagEventID, SourceID: flagSourceID}, true)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return fmt.Errorf("event id %d not found", flagEventID)
		}
	} else {
		f := store.Filter{
			SourceID: flagSourceID,
			Schema:   flagSchema,
			Table:    flagTable,
			Action:   strings.ToUpper(flagAction),
			Limit:    0,
		}
		if flagFrom != "" {
			f.From, err = parseTime(flagFrom)
			if err != nil {
				return fmt.Errorf("invalid --from: %w", err)
			}
		}
		if flagTo != "" {
			f.To, err = parseTime(flagTo)
			if err != nil {
				return fmt.Errorf("invalid --to: %w", err)
			}
		}
		events, err = st.QueryOperationEvents(f, true)
		if err != nil {
			return err
		}
	}

	if len(events) == 0 {
		fmt.Printf("%sNo events found to restore%s\n", dim, reset)
		return nil
	}

	if hasTransactions(events) || (!flagDryRun && flagOutput == "") {
		return runTransactionRestore(cmd, st, events)
	}
	fmt.Println("Legacy preview: source transaction membership unavailable; SQL is not a transaction export.")
	// Generate SQL
	entries := []store.Statement{}
	for _, e := range events {
		s, err := generateRestoreSQL(e)
		if err != nil {
			fmt.Printf("%sSkip event %d: %v%s\n", fgYellow, e.ID, err, reset)
			continue
		}
		entries = append(entries, store.Statement{Event: e, SQL: s})
	}

	if len(entries) == 0 {
		fmt.Printf("%sNo SQL generated%s\n", dim, reset)
		return nil
	}

	// Output ke file
	if flagOutput != "" {
		f, err := os.Create(flagOutput)
		if err != nil {
			return err
		}
		defer f.Close()
		for _, entry := range entries {
			if _, err := fmt.Fprintf(f, "-- event:%d\n%s;\n", entry.Event.ID, entry.SQL); err != nil {
				return err
			}
		}
		fmt.Printf("%sSaved %d statements to %s%s\n", fgGreen, len(entries), flagOutput, reset)
		return nil
	}

	// Preview
	fmt.Printf("%s%d SQL statements generated%s\n\n", bold, len(entries), reset)
	for i, entry := range entries {
		fmt.Printf("%s-- [%d] event id: %d%s\n", dim, i+1, entry.Event.ID, reset)
		fmt.Printf("%s%s%s;\n\n", fgCyan, entry.SQL, reset)
	}

	if flagDryRun {
		fmt.Printf("%s[dry-run] Use --dry-run=false to execute%s\n", fgYellow, reset)
		return nil
	}

	// Konfirmasi sebelum execute
	fmt.Printf("%sExecute %d statements? [y/N]: %s", fgYellow+bold, len(entries), reset)
	reader := bufio.NewReader(os.Stdin)
	answer, _ := reader.ReadString('\n')
	answer = strings.TrimSpace(strings.ToLower(answer))
	if answer != "y" {
		fmt.Printf("%sCancelled%s\n", dim, reset)
		return nil
	}

	return fmt.Errorf("source transaction membership is required for execute; rescan into a new --index")
}

func generateRestoreSQL(e store.Event) (string, error) {
	return sqlgen.Restore(e, cfg.SchemaMapping)
}
