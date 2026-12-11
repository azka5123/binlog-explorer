package parser_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"binlog-explorer/metadata"
	"binlog-explorer/parser"
	"binlog-explorer/store"
	"github.com/go-mysql-org/go-mysql/replication"
)

// Small, offline workloads keep benchmark results independent of live MySQL
// and use a disk-backed index with the same durability settings as the CLI.
func BenchmarkScanSmallFiles(b *testing.B) {
	const files, rows = 20, 100
	for _, mode := range []string{"new", "unchanged", "resume"} {
		b.Run(mode, func(b *testing.B) {
			b.StopTimer()
			dir := b.TempDir()
			paths := make([]string, files)
			data := appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, formatBody())
			data = appendBinlogEvent(data, replication.TABLE_MAP_EVENT, tableBody(1, "first"))
			for i := 0; i < rows; i++ {
				data = appendBinlogEvent(data, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, uint32(i)))
			}
			for i := range paths {
				paths[i] = filepath.Join(dir, fmt.Sprintf("binlog.%06d", i+1))
				if err := os.WriteFile(paths[i], data, 0600); err != nil {
					b.Fatal(err)
				}
			}
			history := &metadata.History{Version: 1, Entries: []metadata.HistoryEntry{{
				SourceID: "bench", Schema: "s", Table: "first",
				From: metadata.Position{File: "binlog.000001", Pos: 4},
				To:   metadata.Position{File: "binlog.000021", Pos: 4},
				Snapshot: metadata.Snapshot{Version: 1,
					Columns:  []metadata.Column{{Name: "id", DataType: "int", ColumnType: "int", PKOrdinal: 1}},
					TableMap: metadata.TableMap{Types: []byte{3}, Meta: []uint16{0}, Nullable: []byte{0}}},
			}}}
			opts := parser.ScanOptions{SourceID: "bench", History: history}
			scan := func(st *store.Store, selected []string, want int, unchanged bool) {
				for _, path := range selected {
					result, err := parser.ScanFile(path, nil, "", nil, st, opts, nil)
					if err != nil || result.AddedEvents != want || result.Unchanged != unchanged || result.Pending {
						b.Fatalf("scan result: %+v, error: %v", result, err)
					}
				}
			}
			var shared *store.Store
			if mode == "unchanged" {
				var err error
				shared, err = store.New(filepath.Join(dir, "unchanged.db"))
				if err != nil {
					b.Fatal(err)
				}
				defer shared.Close()
				scan(shared, paths, rows, false)
			}
			b.ReportAllocs()
			bytes := int64(len(data) * files)
			if mode == "resume" {
				bytes = int64(rows * (replication.EventHeaderSize + len(rowBody(1, false, 0))))
			}
			b.SetBytes(bytes)
			for i := 0; i < b.N; i++ {
				if mode == "unchanged" {
					b.StartTimer()
					scan(shared, paths, 0, true)
					b.StopTimer()
					continue
				}
				st, err := store.New(filepath.Join(dir, fmt.Sprintf("index-%d.db", i)))
				if err != nil {
					b.Fatal(err)
				}
				if mode == "resume" {
					last := paths[len(paths)-1:]
					if err := os.WriteFile(last[0], data, 0600); err != nil {
						b.Fatal(err)
					}
					scan(st, paths, rows, false)
					grown := append([]byte(nil), data...)
					for j := 0; j < rows; j++ {
						grown = appendBinlogEvent(grown, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, uint32(rows+j)))
					}
					if err := os.WriteFile(last[0], grown, 0600); err != nil {
						b.Fatal(err)
					}
					b.StartTimer()
					scan(st, last, rows, false)
				} else {
					b.StartTimer()
					scan(st, paths, rows, false)
				}
				b.StopTimer()
				if err := st.Close(); err != nil {
					b.Fatal(err)
				}
			}
			seconds := b.Elapsed().Seconds()
			if mode == "new" || mode == "unchanged" {
				b.ReportMetric(float64(b.N*files)/seconds, "files/s")
			}
			if mode != "unchanged" {
				count := rows
				if mode == "new" {
					count *= files
				}
				b.ReportMetric(float64(b.N*count)/seconds, "rows/s")
			}
		})
	}
}
