package cmd

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"binlog-explorer/config"
	"binlog-explorer/metadata"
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
	flagClear        bool
	flagWorkers      int
	flagMetadataFile string
)

func init() {
	scanCmd.Flags().BoolVar(&flagClear, "clear", false, "Atomically rebuild each file and its checkpoint")
	scanCmd.Flags().IntVar(&flagWorkers, "workers", 1, "Override scan.workers from config; source transaction scans always run serially")
	scanCmd.Flags().StringVar(&flagMetadataFile, "metadata-file", "", "Historical snapshot JSON; requires coverage for every new row")
	rootCmd.AddCommand(scanCmd)
}

func runScan(cmd *cobra.Command, args []string) error {
	requestedWorkers := cfg.Scan.Workers
	if cmd.Flags().Changed("workers") {
		requestedWorkers = flagWorkers
	}
	if requestedWorkers < 1 {
		return fmt.Errorf("--workers must be at least 1")
	}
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
	if err := st.RequireCurrent(); err != nil {
		return err
	}
	source, err := store.SourceID(dir, flagSourceID)
	if err != nil {
		return err
	}

	var history *metadata.History
	metadataPath := flagMetadataFile
	if metadataPath == "" && !cmd.Flags().Changed("metadata-file") {
		metadataPath = cfg.MetadataFile
	}
	if metadataPath != "" {
		history, err = metadata.LoadHistory(metadataPath)
		if err != nil {
			return err
		}
	}
	scanConfig := cfg.Scan
	scanConfig.Workers = requestedWorkers
	workers := scanConfig.EffectiveWorkers()
	if workers > len(files) {
		workers = len(files)
	}

	fmt.Printf("%s%sBinlog Explorer%s — scan\n", bold, fgCyan, reset)
	fmt.Printf("%sFolder : %s%s\n", dim, dir, reset)
	fmt.Printf("%sIndex  : %s%s\n", dim, getIndex(), reset)
	fmt.Printf("%sSource : %s%s\n", dim, source, reset)
	fmt.Printf("%sFiles  : %d%s\n", dim, len(files), reset)
	fmt.Printf("%sWorkers: %d (requested: %d; source order)%s\n", dim, workers, requestedWorkers, reset)
	fmt.Printf("%sBatch  : %d rows / %d MiB%s\n", dim, scanConfig.BatchRows, scanConfig.BatchBytesMB, reset)
	fmt.Printf("%sGo memory target: %d MiB; max procs: %d%s\n\n", dim, cfg.Resources.MaxMemoryMB, cfg.Resources.MaxProcs, reset)

	start := time.Now()

	fileCh := make(chan string, len(files))
	for _, f := range files {
		fileCh <- f
	}
	close(fileCh)

	type result struct {
		scan parser.ScanResult
		file string
		err  error
	}

	resultCh := make(chan result, workers*2)

	var done atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var blocked bool
			for f := range fileCh {
				base := filepath.Base(f)

				var scanned parser.ScanResult
				var scanErr error
				if blocked {
					scanErr = fmt.Errorf("preceding file failed or is pending; finish it before advancing source")
				} else {
					scanned, scanErr = parser.ScanFile(f, db, getDSN(), cfg.SchemaMapping, st,
						parser.ScanOptions{SourceID: source, Clear: flagClear, History: history, BatchRows: scanConfig.BatchRows, BatchBytes: scanConfig.BatchBytesMB * config.MiB}, nil)
				}
				blocked = blocked || scanErr != nil || scanned.Pending
				d := int(done.Add(1))
				status := fmt.Sprintf("%d new events", scanned.AddedEvents)
				if scanned.Unchanged {
					status = "unchanged"
				}
				if scanned.Pending {
					status += " (pending trailing event)"
				}
				if scanErr != nil {
					status += " (failed; checkpoint retained)"
				}
				fmt.Printf("\r  %s[%d/%d]%s %-35s %s%s%s   ", dim, d, len(files), reset, base, fgGreen, status, reset)
				resultCh <- result{file: base, scan: scanned, err: scanErr}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(resultCh)
	}()

	totalEvents := 0
	failCount, pendingCount, unchangedCount := 0, 0, 0
	for r := range resultCh {
		if r.scan.Pending {
			pendingCount++
		}
		if r.scan.Unchanged {
			unchangedCount++
		}
		totalEvents += r.scan.AddedEvents
		if r.err != nil {
			fmt.Printf("\n%sFAIL %s: %v%s\n", fgRed, r.file, r.err, reset)
			failCount++
		}
	}

	fmt.Println()

	summary, err := st.Summary()
	if err != nil {
		return fmt.Errorf("scan summary: %w", err)
	}
	elapsed := time.Since(start)

	fmt.Println()
	fmt.Println(separator())
	fmt.Printf("%sScan complete%s\n\n", bold, reset)
	fmt.Printf("  %-20s %d\n", "Files scanned", len(files)-failCount)
	fmt.Printf("  %-20s %d\n", "New events", totalEvents)
	fmt.Printf("  %-20s %d\n", "Unchanged files", unchangedCount)
	fmt.Printf("  %-20s %d\n", "Pending files", pendingCount)
	fmt.Printf("  %-20s %s%d%s\n", "INSERT", fgGreen, summary["INSERT"], reset)
	fmt.Printf("  %-20s %s%d%s\n", "UPDATE", fgYellow, summary["UPDATE"], reset)
	fmt.Printf("  %-20s %s%d%s\n", "DELETE", fgRed, summary["DELETE"], reset)
	if failCount > 0 {
		fmt.Printf("  %-20s %s%d%s\n", "FAIL", fgRed, failCount, reset)
	}
	fmt.Printf("  %-20s %.2fs\n\n", "Elapsed", elapsed.Seconds())
	fmt.Println(separator())

	if failCount > 0 {
		return fmt.Errorf("scan failed for %d file(s)", failCount)
	}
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
		if _, _, err := store.FileSequence(name); err == nil {
			files = append(files, filepath.Join(dir, name))
		}
	}
	sort.Slice(files, func(i, j int) bool {
		pi, si, _ := store.FileSequence(filepath.Base(files[i]))
		pj, sj, _ := store.FileSequence(filepath.Base(files[j]))
		if pi != pj {
			return pi < pj
		}
		return si < sj
	})
	return files, nil
}
