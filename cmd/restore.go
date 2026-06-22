package cmd

import (
	"bufio"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"
	_ "github.com/go-sql-driver/mysql"
	"binlog-explorer/store"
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
		all, err := st.QueryEvents(store.Filter{Limit: 0})
		if err != nil {
			return err
		}
		for _, e := range all {
			if e.ID == flagEventID {
				events = append(events, e)
				break
			}
		}
		if len(events) == 0 {
			return fmt.Errorf("event id %d not found", flagEventID)
		}
	} else {
		f := store.Filter{
			Schema: flagSchema,
			Table:  flagTable,
			Action: strings.ToUpper(flagAction),
			Limit:  0,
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
		events, err = st.QueryEvents(f)
		if err != nil {
			return err
		}
	}

	if len(events) == 0 {
		fmt.Printf("%sNo events found to restore%s\n", dim, reset)
		return nil
	}

	// Generate SQL
	sqls := []string{}
	for _, e := range events {
		s, err := generateRestoreSQL(e)
		if err != nil {
			fmt.Printf("%sSkip event %d: %v%s\n", fgYellow, e.ID, err, reset)
			continue
		}
		sqls = append(sqls, s)
	}

	if len(sqls) == 0 {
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
		for _, s := range sqls {
			fmt.Fprintln(f, s+";")
		}
		fmt.Printf("%sSaved %d statements to %s%s\n", fgGreen, len(sqls), flagOutput, reset)
		return nil
	}

	// Preview
	fmt.Printf("%s%d SQL statements generated%s\n\n", bold, len(sqls), reset)
	for i, s := range sqls {
		fmt.Printf("%s-- [%d] event id: %d%s\n", dim, i+1, events[i].ID, reset)
		fmt.Printf("%s%s%s;\n\n", fgCyan, s, reset)
	}

	if flagDryRun {
		fmt.Printf("%s[dry-run] Use --dry-run=false to execute%s\n", fgYellow, reset)
		return nil
	}

	// Konfirmasi sebelum execute
	fmt.Printf("%sExecute %d statements? [y/N]: %s", fgYellow+bold, len(sqls), reset)
	reader := bufio.NewReader(os.Stdin)
	answer, _ := reader.ReadString('\n')
	answer = strings.TrimSpace(strings.ToLower(answer))
	if answer != "y" {
		fmt.Printf("%sCancelled%s\n", dim, reset)
		return nil
	}

	db, err := sql.Open("mysql", getDSN())
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	defer db.Close()

	ok, fail := 0, 0
	for i, s := range sqls {
		if _, err := db.Exec(s); err != nil {
			fmt.Printf("%s[%d] FAIL: %v%s\n", fgRed, i+1, err, reset)
			fail++
		} else {
			fmt.Printf("%s[%d] OK%s\n", fgGreen, i+1, reset)
			ok++
		}
	}
	fmt.Printf("\n%sExecuted: %d OK, %d FAIL%s\n", bold, ok, fail, reset)
	return nil
}

func generateRestoreSQL(e store.Event) (string, error) {
	resolvedSchema := e.SchemaName
	if mapped, ok := cfg.SchemaMapping[e.SchemaName]; ok && mapped != "" {
		resolvedSchema = mapped
	}
	schema := fmt.Sprintf("`%s`.`%s`", resolvedSchema, e.TableName)

	switch e.Action {
	case "DELETE":
		// Restore DELETE → INSERT balik row yang dihapus
		m := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.BeforeJSON), &m); err != nil {
			return "", err
		}
		return buildInsert(schema, m), nil

	case "INSERT":
		// Revert INSERT → DELETE row tersebut
		m := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.AfterJSON), &m); err != nil {
			return "", err
		}
		return buildDelete(schema, m), nil

	case "UPDATE":
		// Revert UPDATE → kembalikan ke nilai before
		before := map[string]interface{}{}
		after := map[string]interface{}{}
		if err := json.Unmarshal([]byte(e.BeforeJSON), &before); err != nil {
			return "", err
		}
		if err := json.Unmarshal([]byte(e.AfterJSON), &after); err != nil {
			return "", err
		}
		return buildUpdate(schema, before, after), nil

	default:
		return "", fmt.Errorf("unknown action: %s", e.Action)
	}
}

func buildInsert(table string, m map[string]interface{}) string {
	cols := []string{}
	vals := []string{}
	for k, v := range m {
		cols = append(cols, fmt.Sprintf("`%s`", k))
		vals = append(vals, sqlValue(v))
	}
	return fmt.Sprintf("INSERT INTO %s (%s) VALUES (%s)",
		table,
		strings.Join(cols, ", "),
		strings.Join(vals, ", "),
	)
}

func buildDelete(table string, m map[string]interface{}) string {
	wheres := []string{}
	for k, v := range m {
		wheres = append(wheres, fmt.Sprintf("`%s` = %s", k, sqlValue(v)))
	}
	return fmt.Sprintf("DELETE FROM %s WHERE %s LIMIT 1",
		table,
		strings.Join(wheres, " AND "),
	)
}

func buildUpdate(table string, before, after map[string]interface{}) string {
	sets := []string{}
	wheres := []string{}
	for k, bv := range before {
		av := after[k]
		bStr := fmt.Sprintf("%v", bv)
		aStr := fmt.Sprintf("%v", av)
		// SET: kembalikan ke nilai before
		sets = append(sets, fmt.Sprintf("`%s` = %s", k, sqlValue(bv)))
		// WHERE: cocokkan dengan nilai after (kondisi saat ini di DB)
		if bStr != aStr {
			wheres = append(wheres, fmt.Sprintf("`%s` = %s", k, sqlValue(av)))
		} else {
			wheres = append(wheres, fmt.Sprintf("`%s` = %s", k, sqlValue(bv)))
		}
	}
	return fmt.Sprintf("UPDATE %s SET %s WHERE %s LIMIT 1",
		table,
		strings.Join(sets, ", "),
		strings.Join(wheres, " AND "),
	)
}

func sqlValue(v interface{}) string {
	if v == nil {
		return "NULL"
	}
	switch val := v.(type) {
	case float64:
		if val == float64(int64(val)) {
			return fmt.Sprintf("%d", int64(val))
		}
		return fmt.Sprintf("%v", val)
	case bool:
		if val {
			return "1"
		}
		return "0"
	default:
		s := fmt.Sprintf("%v", val)
		if isBinaryStr(s) {
			return fmt.Sprintf("x'%s'", hex.EncodeToString([]byte(s)))
		}
		s = strings.ReplaceAll(s, "\\", "\\\\")
		s = strings.ReplaceAll(s, "'", "\\'")
		s = strings.ReplaceAll(s, "\x00", "\\0")
		s = strings.ReplaceAll(s, "\n", "\\n")
		s = strings.ReplaceAll(s, "\r", "\\r")
		s = strings.ReplaceAll(s, "\x1a", "\\Z")
		return fmt.Sprintf("'%s'", s)
	}
}

func isBinaryStr(s string) bool {
	for _, b := range []byte(s) {
		if b < 0x20 && b != 0x09 && b != 0x0A && b != 0x0D {
			return true
		}
		if b > 0x7E {
			return true
		}
	}
	return false
}