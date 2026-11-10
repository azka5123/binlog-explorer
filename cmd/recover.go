package cmd

import (
	"fmt"
	"os"
	"strings"
	"time"

	"binlog-explorer/sqlgen"
	"binlog-explorer/store"
	_ "github.com/go-sql-driver/mysql"
	"github.com/spf13/cobra"
)

var recoverCmd = &cobra.Command{
	Use:   "recover",
	Short: "Generate full recovery SQL from a point in time",
	RunE:  runRecover,
}

var (
	flagRecoverFrom    string
	flagRecoverTo      string
	flagRecoverOutput  string
	flagRecoverSchema  string
	flagRecoverExecute bool
)

// sqlEntry dipakai di recover saja
type sqlEntry struct {
	event  store.Event
	sqlStr string
}

func init() {
	recoverCmd.Flags().StringVar(&flagRecoverFrom, "from", "", "Start time: '2026-05-21 02:00:00'")
	recoverCmd.Flags().StringVar(&flagRecoverTo, "to", "", "End time: '2026-05-21 08:30:00' (opsional)")
	recoverCmd.Flags().StringVar(&flagRecoverOutput, "output", "", "Save SQL to file (opsional)")
	recoverCmd.Flags().StringVar(&flagRecoverSchema, "schema", "", "Filter schema tertentu (opsional)")
	recoverCmd.Flags().BoolVar(&flagRecoverExecute, "execute", false, "Langsung execute ke DB tanpa buat file")
	recoverCmd.MarkFlagRequired("from")
	operationFlags(recoverCmd)
	rootCmd.AddCommand(recoverCmd)
}

// skipEntry menyimpan detail event yang diskip.
type skipEntry struct {
	eventID int64
	action  string
	schema  string
	table   string
	reason  string
	sqlStr  string
}

func runRecover(cmd *cobra.Command, args []string) error {
	from, err := parseTime(flagRecoverFrom)
	if err != nil {
		return fmt.Errorf("invalid --from: %w", err)
	}

	var to time.Time
	if flagRecoverTo != "" {
		to, err = parseTime(flagRecoverTo)
		if err != nil {
			return fmt.Errorf("invalid --to: %w", err)
		}
	}

	st, err := store.New(getIndex())
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer st.Close()

	f := store.Filter{
		SourceID: flagSourceID,
		Schema:   flagRecoverSchema,
		From:     from,
		To:       to,
		Limit:    0,
	}

	events, err := st.QueryOperationEvents(f, false)
	if err != nil {
		return err
	}

	if len(events) == 0 {
		fmt.Printf("%sNo events found%s\n", fgYellow, reset)
		return nil
	}

	if hasTransactions(events) || flagRecoverExecute {
		return runTransactionRecover(cmd, st, events)
	}
	fmt.Println("Legacy preview: source transaction membership unavailable; SQL is not a transaction export.")
	// Hitung per tabel
	tableCount := map[string]map[string]int{}
	for _, e := range events {
		key := e.SchemaName + "." + e.TableName
		if tableCount[key] == nil {
			tableCount[key] = map[string]int{}
		}
		tableCount[key][e.Action]++
	}

	fmt.Printf("%s%d events to recover%s\n", bold, len(events), reset)
	fmt.Printf("\n%sTables affected:%s\n", bold, reset)
	for tbl, actions := range tableCount {
		fmt.Printf("  %-40s INSERT:%-6d UPDATE:%-6d DELETE:%-6d\n",
			tbl, actions["INSERT"], actions["UPDATE"], actions["DELETE"],
		)
	}
	fmt.Println()

	// Generate semua SQL dulu
	var entries []sqlEntry
	skipCount := 0

	for _, e := range events {
		s, err := generateRecoverSQL(e)
		if err != nil {
			fmt.Printf("%sSkip event %d (%s): %v%s\n", fgYellow, e.ID, e.Action, err, reset)
			skipCount++
			continue
		}
		entries = append(entries, sqlEntry{event: e, sqlStr: s})
	}

	// Mode 1: Execute langsung ke DB
	if flagRecoverExecute {
		return executeRecover(entries, skipCount, len(events))
	}

	// Mode 2: Simpan ke file
	if flagRecoverOutput != "" {
		return saveRecoverFile(entries, skipCount, len(events), from)
	}

	// Mode 3: Tidak ada flag → tanya user
	fmt.Printf("%sOptions:%s\n", bold, reset)
	fmt.Printf("  [1] Execute langsung ke DB\n")
	fmt.Printf("  [2] Simpan ke file SQL\n")
	fmt.Printf("  [3] Cancel\n\n")
	fmt.Printf("Pilih [1/2/3]: ")

	var choice string
	fmt.Scanln(&choice)

	switch strings.TrimSpace(choice) {
	case "1":
		return executeRecover(entries, skipCount, len(events))
	case "2":
		fmt.Printf("Nama file output (default: recovery.sql): ")
		fmt.Scanln(&flagRecoverOutput)
		if strings.TrimSpace(flagRecoverOutput) == "" {
			flagRecoverOutput = "recovery.sql"
		}
		return saveRecoverFile(entries, skipCount, len(events), from)
	default:
		fmt.Printf("%sCancelled%s\n", dim, reset)
		return nil
	}
}

func executeRecover(entries []sqlEntry, skipCount, totalEvents int) error {
	return fmt.Errorf("source transaction membership is required for execute; rescan into a new --index")
}

func saveRecoverFile(entries []sqlEntry, skipCount, totalEvents int, from time.Time) error {
	out, err := os.Create(flagRecoverOutput)
	if err != nil {
		return fmt.Errorf("create output: %w", err)
	}
	defer out.Close()

	fmt.Fprintf(out, "-- Recovery SQL\n")
	fmt.Fprintf(out, "-- Generated : %s\n", time.Now().Format("2006-01-02 15:04:05"))
	fmt.Fprintf(out, "-- From      : %s\n", from.Format("2006-01-02 15:04:05"))
	fmt.Fprintf(out, "-- Events    : %d\n\n", totalEvents)
	fmt.Fprintf(out, "SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci;\n")
	fmt.Fprintf(out, "SET sql_mode = '';\n")
	fmt.Fprintf(out, "SET time_zone = '+00:00';\n")

	for _, entry := range entries {
		fmt.Fprintf(out, "-- [%s] %s | event:%d\n",
			entry.event.Action,
			entry.event.Timestamp.Format("2006-01-02 15:04:05"),
			entry.event.ID,
		)
		fmt.Fprintf(out, "%s;\n\n", entry.sqlStr)
	}

	fmt.Printf("%sSaved to %s%s%s\n", fgGreen, bold, flagRecoverOutput, reset)
	fmt.Printf("Execute: %smysql -u root -p dbname < %s%s\n", fgCyan, flagRecoverOutput, reset)
	return nil
}

func writeCmdSkipLog(entries []skipEntry) string {
	path := fmt.Sprintf("recover_skip_%s.log", time.Now().Format("20060102_150405"))
	f, err := os.Create(path)
	if err != nil {
		return ""
	}
	defer f.Close()

	fmt.Fprintf(f, "# Recover Skip Log\n")
	fmt.Fprintf(f, "# Generated : %s\n", time.Now().Format("2006-01-02 15:04:05"))
	fmt.Fprintf(f, "# Total skip: %d\n\n", len(entries))

	// Summary table
	byReason := map[string]int{}
	for _, e := range entries {
		byReason[e.reason]++
	}
	for reason, count := range byReason {
		fmt.Fprintf(f, "# %s: %d\n", reason, count)
	}
	fmt.Fprintln(f)

	// Detail table
	fmt.Fprintf(f, "%-10s %-8s %-35s %s\n", "event_id", "action", "table", "reason")
	fmt.Fprintf(f, "%s\n", strings.Repeat("-", 75))
	for _, e := range entries {
		fmt.Fprintf(f, "%-10d %-8s %-35s %s\n",
			e.eventID, e.action, e.schema+"."+e.table, e.reason)
	}
	fmt.Fprintln(f)

	// SQL statements
	fmt.Fprintf(f, "\n-- SQL Statements (dapat di-run manual setelah fix data)\n\n")
	for _, e := range entries {
		fmt.Fprintf(f, "-- event:%d  [%s]  %s.%s  reason:%s\n",
			e.eventID, e.action, e.schema, e.table, e.reason)
		fmt.Fprintf(f, "%s;\n\n", e.sqlStr)
	}

	return path
}

func isDupErr(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "1062") || strings.Contains(s, "Duplicate entry")
}

// ── Generate SQL (replay maju, bukan revert) ─────────────────────────────────

func generateRecoverSQL(e store.Event) (string, error) {
	return sqlgen.Recover(e, cfg.SchemaMapping)
}
