package cmd

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/spf13/cobra"
	"binlog-explorer/store"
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
		Schema: flagRecoverSchema,
		From:   from,
		To:     to,
		Limit:  0,
	}

	events, err := st.QueryEvents(f)
	if err != nil {
		return err
	}

	if len(events) == 0 {
		fmt.Printf("%sNo events found%s\n", fgYellow, reset)
		return nil
	}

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
	fmt.Printf("%sConnecting to DB...%s\n", dim, reset)

	db, err := sql.Open("mysql", getDSN())
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	defer db.Close()

	if err := db.Ping(); err != nil {
		return fmt.Errorf("ping mysql: %w", err)
	}

	// Setup session: charset, collation, strict mode, FK checks
	for _, stmt := range []string{
		"SET NAMES utf8mb4 COLLATE utf8mb4_unicode_ci",
		"SET foreign_key_checks = 0",
		"SET sql_mode = ''",
		"SET time_zone = '+00:00'",
	} {
		if _, err := db.Exec(stmt); err != nil {
			fmt.Printf("%s⚠ %s: %v%s\n", fgYellow, stmt, err, reset)
		}
	}
	defer db.Exec("SET foreign_key_checks = 1")

	// Debug: tampilkan DB yang dipakai
	var currentDB string
	db.QueryRow("SELECT DATABASE()").Scan(&currentDB)
	fmt.Printf("%sConnected to: %s%s%s\n\n", dim, fgGreen, currentDB, reset)

	fmt.Printf("%sExecuting %d statements...%s\n\n", bold, len(entries), reset)

	okCount := 0
	failCount := 0
	skipCount2 := 0
	var skipLog []skipEntry
	start := time.Now()

	for i, entry := range entries {
		res, err := db.Exec(entry.sqlStr)
		if err != nil {
			if isDupErr(err) {
				skipCount2++
				skipLog = append(skipLog, skipEntry{
					eventID: entry.event.ID,
					action:  entry.event.Action,
					schema:  entry.event.SchemaName,
					table:   entry.event.TableName,
					reason:  "duplicate",
					sqlStr:  entry.sqlStr,
				})
			} else {
				fmt.Printf("\n  %sFAIL%s event %d [%s] %s.%s: %v\n",
					fgRed, reset,
					entry.event.ID, entry.event.Action,
					entry.event.SchemaName, entry.event.TableName, err,
				)
				failCount++
			}
		} else {
			rows, _ := res.RowsAffected()
			if rows == 0 {
				skipCount2++
				skipLog = append(skipLog, skipEntry{
					eventID: entry.event.ID,
					action:  entry.event.Action,
					schema:  entry.event.SchemaName,
					table:   entry.event.TableName,
					reason:  "no_rows_affected",
					sqlStr:  entry.sqlStr,
				})
			} else {
				okCount++
			}
		}
		if (i+1)%200 == 0 || i+1 == len(entries) {
			pct := float64(i+1) / float64(len(entries)) * 100
			fmt.Printf("\r  Progress: %s%d/%d (%.0f%%)%s  ok:%d skip:%d fail:%d   ",
				fgCyan, i+1, len(entries), pct, reset, okCount, skipCount2, failCount,
			)
		}
	}

	fmt.Println()
	elapsed := time.Since(start)

	// Tulis skip log jika ada
	var skipLogPath string
	if len(skipLog) > 0 {
		skipLogPath = writeCmdSkipLog(skipLog)
	}

	fmt.Println()
	fmt.Println(separator())
	fmt.Printf("%sRecover complete%s\n\n", bold, reset)
	fmt.Printf("  %-20s %s%d%s\n", "Success", fgGreen, okCount, reset)
	if failCount > 0 {
		fmt.Printf("  %-20s %s%d%s\n", "Failed", fgRed, failCount, reset)
	}
	totalSkip := skipCount + skipCount2
	if totalSkip > 0 {
		fmt.Printf("  %-20s %s%d%s\n", "Skipped", fgYellow, totalSkip, reset)
	}
	if skipLogPath != "" {
		fmt.Printf("  %-20s %s%s%s\n", "Skip log", fgCyan, skipLogPath, reset)
	}
	fmt.Printf("  %-20s %.2fs\n\n", "Elapsed", elapsed.Seconds())
	fmt.Println(separator())

	return nil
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
	fmt.Fprintf(out, "SET FOREIGN_KEY_CHECKS=0;\n\n")

	for _, entry := range entries {
		fmt.Fprintf(out, "-- [%s] %s | event:%d\n",
			entry.event.Action,
			entry.event.Timestamp.Format("2006-01-02 15:04:05"),
			entry.event.ID,
		)
		fmt.Fprintf(out, "%s;\n\n", entry.sqlStr)
	}

	fmt.Fprintf(out, "SET FOREIGN_KEY_CHECKS=1;\n")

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
	if err == nil { return false }
	s := err.Error()
	return strings.Contains(s, "1062") || strings.Contains(s, "Duplicate entry")
}

// ── Generate SQL (replay maju, bukan revert) ─────────────────────────────────

func generateRecoverSQL(e store.Event) (string, error) {
	resolvedSchema := cfg.SchemaMapping[e.SchemaName]
	if resolvedSchema == "" {
		resolvedSchema = e.SchemaName
	}

	schema := fmt.Sprintf("`%s`.`%s`", resolvedSchema, e.TableName)

	switch e.Action {
	case "INSERT":
		m := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.AfterJSON), &m); err != nil {
			return "", err
		}
		return buildInsertIgnore(schema, m), nil

	case "UPDATE":
		before := map[string]interface{}{}
		after := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.BeforeJSON), &before); err != nil {
			return "", err
		}
		if err := json.Unmarshal([]byte(e.AfterJSON), &after); err != nil {
			return "", err
		}
		return buildUpdateForward(schema, after, before), nil

	case "DELETE":
		m := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.BeforeJSON), &m); err != nil {
			return "", err
		}
		return buildDeleteForward(schema, m), nil

	default:
		return "", fmt.Errorf("unknown action: %s", e.Action)
	}
}

func buildInsertIgnore(table string, m map[string]interface{}) string {
	cols := []string{}
	vals := []string{}
	for k, v := range m {
		cols = append(cols, fmt.Sprintf("`%s`", k))
		vals = append(vals, sqlValue(v))
	}
	return fmt.Sprintf("INSERT IGNORE INTO %s (%s) VALUES (%s)",
		table,
		strings.Join(cols, ", "),
		strings.Join(vals, ", "),
	)
}

func buildUpdateForward(table string, after, before map[string]interface{}) string {
	sets := []string{}
	wheres := []string{}
	for k, av := range after {
		sets = append(sets, fmt.Sprintf("`%s` = %s", k, sqlValue(av)))
	}
	for k, bv := range before {
		wheres = append(wheres, fmt.Sprintf("`%s` = %s", k, sqlValue(bv)))
	}
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s LIMIT 1",
		table,
		strings.Join(sets, ", "),
		strings.Join(wheres, " AND "),
	)
}

func buildDeleteForward(table string, m map[string]interface{}) string {
	wheres := []string{}
	for k, v := range m {
		wheres = append(wheres, fmt.Sprintf("`%s` = %s", k, sqlValue(v)))
	}
	return fmt.Sprintf("DELETE FROM %s WHERE %s LIMIT 1",
		table,
		strings.Join(wheres, " AND "),
	)
}