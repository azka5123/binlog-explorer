package parser_test

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"binlog-explorer/parser"
	"binlog-explorer/store"
	"github.com/go-mysql-org/go-mysql/replication"
)

func scanIndex(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.New(filepath.Join(t.TempDir(), "index.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

func writeFixture(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func oneRowFile() []byte {
	data := appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, formatBody())
	data = appendBinlogEvent(data, replication.TABLE_MAP_EVENT, tableBody(1, "first"))
	return appendBinlogEvent(data, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, 10))
}

func TestIncrementalScanPreservesIDsRestoresContextAndIsolatesSources(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	path := filepath.Join(t.TempDir(), "binlog.000001")
	data := oneRowFile()
	writeFixture(t, path, data)
	opts := parser.ScanOptions{SourceID: "one", BatchRows: 1}
	first, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil)
	if err != nil || first.AddedEvents != 1 || first.NextPos != int64(len(data)) || first.Pending {
		t.Fatalf("initial scan: %+v %v", first, err)
	}
	before, err := st.QueryEvents(store.Filter{SourceID: "one"})
	if err != nil {
		t.Fatal(err)
	}
	cp, err := st.Checkpoint("one", filepath.Base(path))
	if err != nil || cp.NextPos != first.NextPos || cp.EventCount != 1 || len(cp.PrefixSHA256) != 64 || len(cp.HeaderSHA256) != 64 {
		t.Fatalf("checkpoint: %+v %v", cp, err)
	}
	again, err := parser.ScanFile(path, nil, "no-metadata-needed", nil, st, opts, nil)
	if err != nil || !again.Unchanged || again.AddedEvents != 0 {
		t.Fatalf("unchanged scan: %+v %v", again, err)
	}
	// A new row event uses the table map BEFORE the stored checkpoint.
	data = appendBinlogEvent(data, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, 20))
	writeFixture(t, path, data)
	resumed, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil)
	if err != nil || resumed.AddedEvents != 1 || resumed.NextPos != int64(len(data)) {
		t.Fatalf("resume without a new table map: %+v %v", resumed, err)
	}
	after, err := st.QueryEvents(store.Filter{SourceID: "one"})
	if err != nil || len(after) != 2 || !reflect.DeepEqual(before[0], after[0]) || after[1].PKValue != "20" {
		t.Fatalf("resume duplicated/replaced old events: %+v %v", after, err)
	}
	opts.SourceID = "two"
	if second, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil); err != nil || second.AddedEvents != 2 {
		t.Fatalf("independent source: %+v %v", second, err)
	}
	opts.SourceID = "one"
	rotated := filepath.Join(filepath.Dir(path), "binlog.000002")
	writeFixture(t, rotated, oneRowFile())
	if rotatedScan, err := parser.ScanFile(rotated, db, "fixture", nil, st, opts, nil); err != nil || rotatedScan.AddedEvents != 1 {
		t.Fatalf("rotated file: %+v %v", rotatedScan, err)
	}
	events, err := st.QueryOperationEvents(store.Filter{SourceID: "one"}, false)
	if err != nil || len(events) != 3 || events[2].FileSequence != 2 {
		t.Fatalf("rotation order: %+v %v", events, err)
	}
}

func TestTrailingHeadersAndBodiesResumeOnlyAfterCompleteEvents(t *testing.T) {
	for _, tailBytes := range []int{8, replication.EventHeaderSize + 2} {
		t.Run(fmt.Sprintf("tail_%d_bytes", tailBytes), func(t *testing.T) {
			db, st := columnDB(t), scanIndex(t)
			path := filepath.Join(t.TempDir(), "binlog.000001")
			prefix := oneRowFile()
			full := appendBinlogEvent(append([]byte(nil), prefix...), replication.WRITE_ROWS_EVENTv2, rowBody(1, false, 20))
			writeFixture(t, path, full[:len(prefix)+tailBytes])
			opts := parser.ScanOptions{SourceID: "one", BatchRows: 1}
			pending, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil)
			if err != nil || !pending.Pending || pending.AddedEvents != 1 || pending.NextPos != int64(len(prefix)) {
				t.Fatalf("trailing event: %+v %v", pending, err)
			}
			unchanged, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil)
			if err != nil || !unchanged.Pending || !unchanged.Unchanged || unchanged.AddedEvents != 0 {
				t.Fatalf("pending retry: %+v %v", unchanged, err)
			}
			writeFixture(t, path, full)
			complete, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil)
			if err != nil || complete.Pending || complete.AddedEvents != 1 || complete.NextPos != int64(len(full)) {
				t.Fatalf("completed tail: %+v %v", complete, err)
			}
		})
	}
}

func TestRetryAfterCommittedBatchDoesNotLoseOrDuplicateRows(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	path := filepath.Join(t.TempDir(), "binlog.000001")
	prefix := oneRowFile()
	// Structurally complete binary event with an incomplete UPDATE row pair.
	broken := appendBinlogEvent(append([]byte(nil), prefix...), replication.UPDATE_ROWS_EVENTv2, rowBody(1, true, 10))
	writeFixture(t, path, broken)
	opts := parser.ScanOptions{SourceID: "one", BatchRows: 1}
	failed, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil)
	if err == nil || failed.AddedEvents != 1 || failed.NextPos != int64(len(prefix)) {
		t.Fatalf("failure after commit: %+v %v", failed, err)
	}
	before, err := st.QueryEvents(store.Filter{})
	if err != nil || len(before) != 1 {
		t.Fatalf("committed prefix unavailable: %+v %v", before, err)
	}
	fixed := appendBinlogEvent(append([]byte(nil), prefix...), replication.UPDATE_ROWS_EVENTv2, rowBody(1, true, 10, 20))
	writeFixture(t, path, fixed)
	resumed, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil)
	if err != nil || resumed.AddedEvents != 1 {
		t.Fatalf("retry: %+v %v", resumed, err)
	}
	after, err := st.QueryEvents(store.Filter{})
	if err != nil || len(after) != 2 || !reflect.DeepEqual(before[0], after[0]) {
		t.Fatalf("retry changed old row: %+v %v", after, err)
	}
}

func TestScanDetectsChangedPrefixTruncationAndAtomicClearFailure(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	path := filepath.Join(t.TempDir(), "binlog.000001")
	data := oneRowFile()
	writeFixture(t, path, data)
	opts := parser.ScanOptions{SourceID: "one", BatchRows: 1}
	if _, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil); err != nil {
		t.Fatal(err)
	}
	before, _ := st.QueryEvents(store.Filter{})
	cp, _ := st.Checkpoint("one", filepath.Base(path))
	changed := append([]byte(nil), data...)
	changed[len(changed)-1] ^= 1
	writeFixture(t, path, changed)
	if _, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil); err == nil || !strings.Contains(err.Error(), "prefix changed") {
		t.Fatalf("replacement accepted: %v", err)
	}
	writeFixture(t, path, data[:len(data)-1])
	if _, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil); err == nil || !strings.Contains(err.Error(), "truncated") {
		t.Fatalf("truncation accepted: %v", err)
	}
	opts.Clear = true
	// The first clear batch writes new rows but remains uncommitted; a later
	// invalid event must roll back the entire replacement and its checkpoint.
	broken := appendBinlogEvent(append([]byte(nil), data...), replication.UPDATE_ROWS_EVENTv2, rowBody(1, true, 10))
	writeFixture(t, path, broken)
	if result, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil); err == nil || result.AddedEvents != 0 {
		t.Fatalf("failed clear published rows: %+v %v", result, err)
	}
	after, _ := st.QueryEvents(store.Filter{})
	afterCP, _ := st.Checkpoint("one", filepath.Base(path))
	if !reflect.DeepEqual(before, after) || cp != afterCP {
		t.Fatal("failed clear changed existing IDs/data/checkpoint")
	}
	writeFixture(t, path, broken[:len(data)+8])
	if _, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil); err == nil || !strings.Contains(err.Error(), "complete snapshot") {
		t.Fatalf("clear accepted an incomplete tail: %v", err)
	}
	writeFixture(t, path, changed)
	if rebuilt, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil); err != nil || rebuilt.AddedEvents != 1 {
		t.Fatalf("clear replacement: %+v %v", rebuilt, err)
	}
	newCP, _ := st.Checkpoint("one", filepath.Base(path))
	if newCP.PrefixSHA256 == cp.PrefixSHA256 || newCP.EventCount != 1 {
		t.Fatal("successful clear did not replace checkpoint")
	}
}

func TestScanUsesSnapshotAndBoundedBatchCallbacks(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	path := filepath.Join(t.TempDir(), "binlog.000001")
	data := oneRowFile()
	for i := 0; i < 1000; i++ {
		data = appendBinlogEvent(data, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, uint32(i+20)))
	}
	writeFixture(t, path, data)
	snapshot := len(data)
	last, calls := 0, 0
	result, err := parser.ScanFile(path, db, "fixture", nil, st, parser.ScanOptions{SourceID: "one", BatchRows: 7}, func(_ string, count int) {
		if count-last > 7 {
			t.Fatalf("batch exceeded row limit: %d", count-last)
		}
		last, calls = count, calls+1
		if calls == 1 {
			// Appending during scan must be left for the next fixed-size snapshot.
			data = appendBinlogEvent(data, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, 9999))
			file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0600)
			if err != nil {
				t.Fatal(err)
			}
			_, err = file.Write(data[snapshot:])
			file.Close()
			if err != nil {
				t.Fatal(err)
			}
		}
	})
	if err != nil || result.AddedEvents != 1001 || result.NextPos != int64(snapshot) || calls < 140 {
		t.Fatalf("snapshot/batches: %+v calls=%d %v", result, calls, err)
	}
	resumed, err := parser.ScanFile(path, db, "fixture", nil, st, parser.ScanOptions{SourceID: "one"}, nil)
	if err != nil || resumed.AddedEvents != 1 || resumed.NextPos != int64(len(data)) {
		t.Fatalf("new snapshot: %+v %v", resumed, err)
	}
}

func TestScanRejectsInvalidHeaderMissingMapsAndInvalidLimits(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	path := filepath.Join(t.TempDir(), "binlog.000001")
	for _, data := range [][]byte{
		appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.WRITE_ROWS_EVENTv2, rowBody(1, false, 1)),
		appendBinlogEvent(appendBinlogEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, formatBody()), replication.WRITE_ROWS_EVENTv2, rowBody(1, false, 1)),
	} {
		writeFixture(t, path, data)
		if _, err := parser.ScanFile(path, db, "fixture", nil, st, parser.ScanOptions{SourceID: "one"}, nil); err == nil {
			t.Fatal("missing format/table map accepted")
		}
	}
	invalid := oneRowFile()
	binary.LittleEndian.PutUint32(invalid[4+9:], 18)
	writeFixture(t, path, invalid)
	if _, err := parser.ScanFile(path, db, "fixture", nil, st, parser.ScanOptions{SourceID: "one"}, nil); err == nil || !strings.Contains(err.Error(), "invalid event size") {
		t.Fatalf("invalid event size treated as pending: %v", err)
	}
	if _, err := parser.ScanFile(path, db, "fixture", nil, st, parser.ScanOptions{SourceID: "one", BatchRows: -1}, nil); err == nil {
		t.Fatal("negative batch limit accepted")
	}
}

func appendChecksummedEvent(data []byte, kind replication.EventType, body []byte) []byte {
	start := len(data)
	body = append(append([]byte(nil), body...), 0, 0, 0, 0)
	data = appendBinlogEvent(data, kind, body)
	binary.LittleEndian.PutUint32(data[len(data)-4:], crc32.ChecksumIEEE(data[start:len(data)-4]))
	return data
}

func TestIncrementalChecksumFailureKeepsCommittedPrefixForRetry(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	path := filepath.Join(t.TempDir(), "binlog.000001")
	format := formatBody()
	format[len(format)-5] = byte(replication.BINLOG_CHECKSUM_ALG_CRC32)
	data := appendChecksummedEvent(append([]byte(nil), replication.BinLogFileHeader...), replication.FORMAT_DESCRIPTION_EVENT, format[:len(format)-4])
	data = appendChecksummedEvent(data, replication.TABLE_MAP_EVENT, tableBody(1, "first"))
	data = appendChecksummedEvent(data, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, 10))
	completePrefix := len(data)
	good := appendChecksummedEvent(data, replication.WRITE_ROWS_EVENTv2, rowBody(1, false, 20))
	bad := append([]byte(nil), good...)
	// Active FDE checksum ignores the mutable in-use bit. On retry the file is
	// closed and this bit is cleared; its indexed fingerprint must remain valid.
	bad[4+17] |= byte(replication.LOG_EVENT_BINLOG_IN_USE_F)
	bad[len(bad)-5] ^= 1
	writeFixture(t, path, bad)
	opts := parser.ScanOptions{SourceID: "one", BatchRows: 1}
	result, err := parser.ScanFile(path, db, "crc", nil, st, opts, nil)
	if err == nil || !strings.Contains(err.Error(), "checksum") || result.Pending || result.AddedEvents != 1 || result.NextPos != int64(completePrefix) {
		t.Fatalf("checksum failure: %+v %v", result, err)
	}
	writeFixture(t, path, good)
	resumed, err := parser.ScanFile(path, db, "crc", nil, st, opts, nil)
	if err != nil || resumed.AddedEvents != 1 || resumed.NextPos != int64(len(good)) {
		t.Fatalf("retry repaired checksum: %+v %v", resumed, err)
	}
}

func TestSequentialIncrementalFilesKeepStableOrderingAndRejectEarlierClear(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	dir := t.TempDir()
	files := []string{"binlog.000001", "binlog.000002", "binlog.000003"}
	for _, file := range files {
		writeFixture(t, filepath.Join(dir, file), oneRowFile())
	}
	for round := 0; round < 2; round++ {
		for _, file := range files {
			if _, err := parser.ScanFile(filepath.Join(dir, file), db, "serial", nil, st, parser.ScanOptions{SourceID: "one", BatchRows: 1}, nil); err != nil {
				t.Fatal(err)
			}
		}
		rows, err := st.QueryOperationEvents(store.Filter{SourceID: "one"}, false)
		if err != nil || len(rows) != 3 {
			t.Fatalf("serial rows: %d %v", len(rows), err)
		}
		for i := range rows {
			if rows[i].FileSequence != int64(i+1) {
				t.Fatal("source order differs")
			}
		}
	}
	if _, err := parser.ScanFile(filepath.Join(dir, files[0]), db, "serial", nil, st, parser.ScanOptions{SourceID: "one", Clear: true}, nil); err == nil {
		t.Fatal("clear invalidated later transaction checkpoints")
	}
}

func TestMagicOnlyFileRemainsPendingUntilFormatIsComplete(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	path := filepath.Join(t.TempDir(), "binlog.000001")
	writeFixture(t, path, replication.BinLogFileHeader)
	opts := parser.ScanOptions{SourceID: "one"}
	for i := 0; i < 2; i++ {
		result, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil)
		if err != nil || !result.Pending || result.NextPos != 4 || result.AddedEvents != 0 {
			t.Fatalf("magic-only scan: %+v %v", result, err)
		}
	}
	writeFixture(t, path, oneRowFile())
	if result, err := parser.ScanFile(path, db, "fixture", nil, st, opts, nil); err != nil || result.Pending || result.AddedEvents != 1 {
		t.Fatalf("initial format completed: %+v %v", result, err)
	}
}

func TestLargeRowEventIsNotSplitAcrossCheckpoints(t *testing.T) {
	db, st := columnDB(t), scanIndex(t)
	path := filepath.Join(t.TempDir(), "binlog.000001")
	data, writePos, updatePos := fixtureBinlog()
	writeFixture(t, path, data)
	counts := []int{}
	result, err := parser.ScanFile(path, db, "fixture", nil, st, parser.ScanOptions{SourceID: "one", BatchRows: 1, BatchBytes: 1}, func(_ string, count int) {
		counts = append(counts, count)
	})
	if err != nil || result.AddedEvents != 4 || !validUnsplitProgress(counts) {
		t.Fatalf("binary events were split: %+v batches=%v %v", result, counts, err)
	}
	rows, err := st.QueryOperationEvents(store.Filter{}, false)
	if err != nil || len(rows) != 4 || rows[0].EventStartPos != writePos || rows[1].EventStartPos != writePos || rows[2].EventStartPos != updatePos || rows[3].EventStartPos != updatePos {
		t.Fatalf("large-event row identities: %+v %v", rows, err)
	}
}

func validUnsplitProgress(counts []int) bool {
	prev := 0
	for _, n := range counts {
		if n < prev || (n != 0 && n != 2 && n != 4) {
			return false
		}
		prev = n
	}
	return prev == 4
}
