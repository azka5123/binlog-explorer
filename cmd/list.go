package cmd

import (
	"fmt"
	"strings"
	"time"

	"binlog-explorer/metadata"
	"binlog-explorer/rowdata"
	"binlog-explorer/store"
	"github.com/spf13/cobra"
)

var listCmd = &cobra.Command{
	Use:   "list",
	Short: "List indexed events with optional filters",
	RunE:  runList,
}

var (
	flagSchema      string
	flagTable       string
	flagAction      string
	flagFrom        string
	flagTo          string
	flagLimit       int
	flagListPK      string
	flagListKey     string
	flagPageSize    int
	flagCursor      string
	flagListEventID int64
)

func init() {
	listCmd.Flags().StringVar(&flagSchema, "schema", "", "Filter by schema name")
	listCmd.Flags().StringVar(&flagTable, "table", "", "Filter by table name")
	listCmd.Flags().StringVar(&flagAction, "action", "", "Filter by action: INSERT|UPDATE|DELETE")
	listCmd.Flags().StringVar(&flagFrom, "from", "", "From timestamp: 2026-05-21 08:00:00")
	listCmd.Flags().StringVar(&flagTo, "to", "", "To timestamp: 2026-05-21 09:00:00")
	listCmd.Flags().IntVar(&flagLimit, "limit", 50, "Max events to show (0 = unlimited)")

	listCmd.Flags().StringVar(&flagListPK, "pk", "", "Exact single-column recorded PK value (before or after)")
	listCmd.Flags().StringVar(&flagListKey, "key", "", "Complete typed composite/single key JSON (before or after)")
	listCmd.Flags().IntVar(&flagPageSize, "page-size", 0, "Paged summaries: 1–200 events; fetch full row with --event-id")
	listCmd.Flags().StringVar(&flagCursor, "cursor", "", "Continue paged summaries with the previous Next cursor")
	listCmd.Flags().Int64Var(&flagListEventID, "event-id", 0, "Read one event ID in the selected source")
	rootCmd.AddCommand(listCmd)
}

func runList(cmd *cobra.Command, args []string) error {
	if flagLimit < 0 || flagPageSize < 0 || flagPageSize > store.MaxPageSize || flagListEventID < 0 {
		return fmt.Errorf("invalid limit/page size/event ID")
	}
	if flagPageSize > 0 || flagCursor != "" {
		if flagListEventID > 0 || cmd.Flags().Changed("limit") {
			return fmt.Errorf("paged summaries use --page-size/--cursor; use --event-id separately for detail")
		}
	}
	if flagListEventID > 0 && (flagListPK != "" || flagListKey != "" || flagSchema != "" || flagTable != "" || flagAction != "" || flagFrom != "" || flagTo != "" || cmd.Flags().Changed("limit")) {
		return fmt.Errorf("event detail uses --event-id and --source-id; omit range/key/page filters")
	}
	st, err := store.New(getIndex())
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer st.Close()

	f := store.Filter{
		SourceID: flagSourceID,
		Schema:   flagSchema,
		Table:    flagTable,
		Action:   strings.ToUpper(flagAction),
		Limit:    flagLimit,
		PK:       flagListPK, Key: flagListKey,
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

	if flagListEventID > 0 {
		detail, err := st.InspectEvent(cmd.Context(), flagListEventID, flagSourceID)
		if err != nil {
			return err
		}
		e := detail.Event
		if t := detail.Transaction; t != nil {
			fmt.Printf("Transaction: %s | status:%s | GTID:%s | rows:%d | ordinal:%d\n", t.ID, t.Status, t.GTID, t.RowCount, e.TransactionOrdinal)
		}

		for _, key := range []struct{ label, raw string }{{"before", e.BeforeKeyJSON}, {"after", e.AfterKeyJSON}} {
			value, err := metadata.KeyFilterJSON(key.raw)
			if err != nil {
				return err
			}
			if value != "" {
				fmt.Printf("Key %s (use --key): %s\n", key.label, value)
			}
		}
		printEvent(e)
		return nil
	}
	if flagPageSize > 0 || flagCursor != "" {
		page, err := st.QueryPage(cmd.Context(), f, store.PageRequest{Size: flagPageSize, Cursor: flagCursor})
		if err != nil {
			return err
		}
		fmt.Printf("%d event summaries (high-water id:%d)\n", len(page.Events), page.HighWaterID)
		for _, e := range page.Events {
			fmt.Printf("id:%d  %s  %s.%s  source:%s  %s:%d row:%d  key:%s\n", e.ID, e.Action, e.SchemaName, e.TableName, e.SourceID, e.File, e.EventStartPos, e.RowIndex, e.PKValue)
		}
		fmt.Printf("Page cursor: %s\n", page.Cursor)
		if page.NextCursor != "" {
			fmt.Printf("Next cursor: %s\n", page.NextCursor)
		}
		return nil
	}
	events, err := st.QueryEventsContext(cmd.Context(), f)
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
	if e.SourceID != "" {
		fmt.Printf("%sSource: %s | %s:%d row:%d%s\n", dim, e.SourceID, e.File, e.EventStartPos, e.RowIndex, reset)
	}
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
		printJSON("after ", e.AfterJSON, e.RowEncodingVersion)
	case "DELETE":
		printJSON("before", e.BeforeJSON, e.RowEncodingVersion)
	case "UPDATE":
		if flagListEventID > 0 {
			printJSON("before", e.BeforeJSON, e.RowEncodingVersion)
			printJSON("after", e.AfterJSON, e.RowEncodingVersion)
			fmt.Println("  Changed columns:")
		}
		printDiff(e.BeforeJSON, e.AfterJSON, e.RowEncodingVersion)
	}
	fmt.Println()
}

func printJSON(label, raw string, version int) {
	if raw == "" {
		return
	}
	row, err := rowdata.Decode(raw, version)
	if err != nil {
		fmt.Printf("  %s image: %v\n", label, err)
		return
	}
	for _, key := range row.Keys() {
		fmt.Printf("  %s%-30s%s %s\n", dim, key, reset, formatVal(row[key]))
	}
}

func printDiff(beforeRaw, afterRaw string, version int) {
	before, err := rowdata.Decode(beforeRaw, version)
	if err != nil {
		fmt.Printf("  before image: %v\n", err)
		return
	}
	after, err := rowdata.Decode(afterRaw, version)
	if err != nil {
		fmt.Printf("  after image: %v\n", err)
		return
	}
	changes := rowdata.Diff(before, after)
	for _, change := range changes {
		fmt.Printf("  %s%-30s%s\n    %sbefore%s  %s\n    %safter%s   %s\n\n", bold, change.Column, reset, fgRed, reset, change.Before, fgGreen, reset, change.After)
	}
	if len(changes) == 0 {
		fmt.Printf("  %s(no changes)%s\n", dim, reset)
	}
}

func formatVal(v rowdata.Value) string {
	if v.Type == "null" {
		return dim + v.Display() + reset
	}
	if v.Type == "text" {
		return fgCyan + v.Display() + reset
	}
	return fgYellow + v.Display() + reset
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
