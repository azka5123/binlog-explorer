package cmd

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/spf13/cobra"
	"binlog-explorer/store"
)

var listCmd = &cobra.Command{
	Use:   "list",
	Short: "List indexed events with optional filters",
	RunE:  runList,
}

var (
	flagSchema string
	flagTable  string
	flagAction string
	flagFrom   string
	flagTo     string
	flagLimit  int
)

func init() {
	listCmd.Flags().StringVar(&flagSchema, "schema", "", "Filter by schema name")
	listCmd.Flags().StringVar(&flagTable, "table", "", "Filter by table name")
	listCmd.Flags().StringVar(&flagAction, "action", "", "Filter by action: INSERT|UPDATE|DELETE")
	listCmd.Flags().StringVar(&flagFrom, "from", "", "From timestamp: 2026-05-21 08:00:00")
	listCmd.Flags().StringVar(&flagTo, "to", "", "To timestamp: 2026-05-21 09:00:00")
	listCmd.Flags().IntVar(&flagLimit, "limit", 50, "Max events to show (0 = unlimited)")
	rootCmd.AddCommand(listCmd)
}

func runList(cmd *cobra.Command, args []string) error {
	st, err := store.New(getIndex())
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer st.Close()

	f := store.Filter{
		Schema: flagSchema,
		Table:  flagTable,
		Action: strings.ToUpper(flagAction),
		Limit:  flagLimit,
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

	events, err := st.QueryEvents(f)
	if err != nil {
		return err
	}

	if len(events) == 0 {
		fmt.Printf("%sNo events found%s\n", dim, reset)
		return nil
	}

	fmt.Printf("%s%d events found%s\n\n", bold, len(events), reset)

	for _, e := range events {
		printEvent(e)
	}
	return nil
}

func printEvent(e store.Event) {
	fmt.Println(separator())
	fmt.Printf("%s  %s%s%s.%s%s  %s%s%s  %sid:%d%s\n\n",
		actionBadge(e.Action),
		bold+fgMagenta, e.SchemaName, reset,
		bold+fgBlue+e.TableName, reset,
		dim, e.Timestamp.Format("2006-01-02 15:04:05"), reset,
		dim, e.ID, reset,
	)

	switch e.Action {
	case "INSERT":
		printJSON("after ", e.AfterJSON)
	case "DELETE":
		printJSON("before", e.BeforeJSON)
	case "UPDATE":
		printDiff(e.BeforeJSON, e.AfterJSON)
	}
	fmt.Println()
}

func printJSON(label, raw string) {
	if raw == "" {
		return
	}
	m := map[string]interface{}{}
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		fmt.Printf("  %s\n", raw)
		return
	}
	for k, v := range m {
		fmt.Printf("  %s%-30s%s %s\n", dim, k, reset, formatVal(v))
	}
}

func printDiff(beforeRaw, afterRaw string) {
	before := map[string]interface{}{}
	after := map[string]interface{}{}
	_ = json.Unmarshal([]byte(beforeRaw), &before)
	_ = json.Unmarshal([]byte(afterRaw), &after)

	changed := false
	for k, bv := range before {
		av := after[k]
		bStr := fmt.Sprintf("%v", bv)
		aStr := fmt.Sprintf("%v", av)
		if bStr != aStr {
			changed = true
			fmt.Printf("  %s%-30s%s\n", bold, k, reset)
			fmt.Printf("    %sbefore%s  %s\n", fgRed, reset, formatVal(bv))
			fmt.Printf("    %safter%s   %s\n\n", fgGreen, reset, formatVal(av))
		}
	}
	if !changed {
		fmt.Printf("  %s(no changes)%s\n", dim, reset)
	}
}

func formatVal(v interface{}) string {
	if v == nil {
		return dim + "NULL" + reset
	}
	switch val := v.(type) {
	case string:
		return fgCyan + fmt.Sprintf("%q", val) + reset
	case float64:
		if val == float64(int64(val)) {
			return fgYellow + fmt.Sprintf("%d", int64(val)) + reset
		}
		return fgYellow + fmt.Sprintf("%v", val) + reset
	default:
		return fmt.Sprintf("%v", val)
	}
}

func parseTime(s string) (time.Time, error) {
	layouts := []string{
		"2006-01-02 15:04:05",
		"2006-01-02 15:04",
		"2006-01-02",
	}
	for _, l := range layouts {
		if t, err := time.ParseInLocation(l, s, time.Local); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("use format: 2006-01-02 15:04:05")
}
