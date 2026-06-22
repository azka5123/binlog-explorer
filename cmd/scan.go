package cmd

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"binlog-explorer/parser"
	"binlog-explorer/store"
	_ "github.com/go-sql-driver/mysql"
	"github.com/spf13/cobra"
)

var scanCmd = &cobra.Command{
	Use:   "scan [folder]",
	Short: "Scan binlog folder and index events into SQLite",
	Args:  cobra.ExactArgs(1),
	RunE:  runScan,
}

var (
	flagClear   bool
	flagWorkers int
)

func init() {
	scanCmd.Flags().BoolVar(&flagClear, "clear", false, "Clear existing index before scanning")
	scanCmd.Flags().IntVar(&flagWorkers, "workers", 4, "Parallel workers for scanning")
	rootCmd.AddCommand(scanCmd)
}

func runScan(cmd *cobra.Command, args []string) error {
	parser.ClearCache()
	dir := args[0]

	files, err := findBinlogFiles(dir)
	if err != nil {
		return fmt.Errorf("scan folder: %w", err)
	}
	if len(files) == 0 {
		fmt.Printf("%sNo binlog files found in: %s%s\n", fgYellow, dir, reset)
		return nil
	}

	db, err := sql.Open("mysql", getDSN())
	if err != nil {
		return fmt.Errorf("open mysql: %w", err)
	}
	defer db.Close()

	st, err := store.New(getIndex())
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer st.Close()

	fmt.Printf("%s%sBinlog Explorer%s — scan\n", bold, fgCyan, reset)
	fmt.Printf("%sFolder : %s%s\n", dim, dir, reset)
	fmt.Printf("%sIndex  : %s%s\n", dim, getIndex(), reset)
	fmt.Printf("%sFiles  : %d%s\n", dim, len(files), reset)
	fmt.Printf("%sWorkers: %d%s\n\n", dim, flagWorkers, reset)

	start := time.Now()

	fileCh := make(chan string, len(files))
	for _, f := range files {
		fileCh <- f
	}
	close(fileCh)

	type result struct {
		events  []store.Event
		file    string
		err     error
		skipped bool
	}

	resultCh := make(chan result, flagWorkers*2)

	var done atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < flagWorkers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for f := range fileCh {
				base := filepath.Base(f)

				if !flagClear && st.IsFileScanned(base) {
					d := int(done.Add(1))
					fmt.Printf("\r  %s[%d/%d]%s %-35s %sskip%s   ",
						dim, d, len(files), reset, base, dim, reset,
					)
					resultCh <- result{file: base, skipped: true}
					continue
				}

				if flagClear {
					_ = st.ClearFile(base)
				}

				// Pass cfg.SchemaMapping ke ParseFile
				events, err := parser.ParseFile(f, db, cfg.MySQL.DSN(), cfg.SchemaMapping, nil)
				d := int(done.Add(1))
				fmt.Printf("\r  %s[%d/%d]%s %-35s %s%d events%s   ",
					dim, d, len(files), reset,
					base, fgGreen, len(events), reset,
				)
				resultCh <- result{file: base, events: events, err: err}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(resultCh)
	}()

	totalEvents := 0
	failCount := 0
	for r := range resultCh {
		if r.skipped {
			continue
		}
		if r.err != nil {
			fmt.Printf("\n%sFAIL %s: %v%s\n", fgRed, r.file, r.err, reset)
			failCount++
			continue
		}
		if err := st.InsertBatch(r.events); err != nil {
			fmt.Printf("\n%sFAIL write %s: %v%s\n", fgRed, r.file, err, reset)
			failCount++
			continue
		}
		_ = st.MarkFileScanned(r.file, len(r.events))
		totalEvents += len(r.events)
	}

	fmt.Println()

	summary, _ := st.Summary()
	elapsed := time.Since(start)

	fmt.Println()
	fmt.Println(separator())
	fmt.Printf("%sScan complete%s\n\n", bold, reset)
	fmt.Printf("  %-20s %d\n", "Files scanned", len(files)-failCount)
	fmt.Printf("  %-20s %d\n", "Total events", totalEvents)
	fmt.Printf("  %-20s %s%d%s\n", "INSERT", fgGreen, summary["INSERT"], reset)
	fmt.Printf("  %-20s %s%d%s\n", "UPDATE", fgYellow, summary["UPDATE"], reset)
	fmt.Printf("  %-20s %s%d%s\n", "DELETE", fgRed, summary["DELETE"], reset)
	if failCount > 0 {
		fmt.Printf("  %-20s %s%d%s\n", "FAIL", fgRed, failCount, reset)
	}
	fmt.Printf("  %-20s %.2fs\n\n", "Elapsed", elapsed.Seconds())
	fmt.Println(separator())

	return nil
}

func findBinlogFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if strings.HasPrefix(name, "mysql-bin.") || strings.HasPrefix(name, "binlog.") {
			files = append(files, filepath.Join(dir, name))
		}
	}
	sort.Strings(files)
	return files, nil
}