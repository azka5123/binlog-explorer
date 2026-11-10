package parser

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"binlog-explorer/metadata"
	"binlog-explorer/store"
	"binlog-explorer/transactions"
	"github.com/go-mysql-org/go-mysql/replication"
)

const DefaultBatchRows = 500
const DefaultBatchBytes = 4 * 1024 * 1024

type ScanOptions struct {
	History    *metadata.History
	SourceID   string
	Clear      bool
	BatchRows  int // Zero uses the default; one binary event is never split.
	BatchBytes int // Approximate encoded row bytes; one event can exceed this.
}

type ScanResult struct {
	AddedEvents  int
	NextPos      int64
	ObservedSize int64
	Pending      bool // Snapshot ends with a header/body that is still incomplete.
	Unchanged    bool
}

func prefixHash(file *os.File, size int64) (string, error) {
	h := sha256.New()
	// MySQL toggles BINLOG_IN_USE in the first FDE when closing an active file.
	// Its checksum was calculated with that flag cleared. Canonicalize only
	// this mutable bit; every other indexed byte remains part of the fingerprint.
	firstSize := int64(4 + replication.EventHeaderSize)
	if firstSize > size {
		firstSize = size
	}
	first := make([]byte, int(firstSize))
	if _, err := file.ReadAt(first, 0); err != nil {
		return "", err
	}
	if len(first) >= 4+replication.EventHeaderSize {
		normalizeFormatHeader(first[4:])
	}
	h.Write(first)
	if n, err := io.Copy(h, io.NewSectionReader(file, firstSize, size-firstSize)); err != nil || n != size-firstSize {
		return "", fmt.Errorf("cannot read the indexed file prefix")
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func normalizeFormatHeader(raw []byte) {
	if len(raw) >= replication.EventHeaderSize && replication.EventType(raw[4]) == replication.FORMAT_DESCRIPTION_EVENT {
		flags := binary.LittleEndian.Uint16(raw[17:19])
		binary.LittleEndian.PutUint16(raw[17:19], flags & ^replication.LOG_EVENT_BINLOG_IN_USE_F)
	}
}

func verifySnapshot(file *os.File, path string, original os.FileInfo, size int64) error {
	current, err := file.Stat()
	if err != nil {
		return err
	}
	nameInfo, err := os.Stat(path)
	if err != nil {
		return err
	}
	if !os.SameFile(original, nameInfo) || current.Size() < size {
		return fmt.Errorf("binlog was replaced or truncated during scan; retry with a stable file")
	}
	return nil
}

// Parse reports missing table maps as errors; ParseSingleEvent can silently
// swallow them. Do not include go-mysql's raw row dump in a scan error.
func decodeEvent(p *replication.BinlogParser, raw []byte) (event *replication.BinlogEvent, err error) {
	defer func() {
		if recover() != nil {
			event, err = nil, fmt.Errorf("invalid binary event payload")
		}
	}()
	normalizeFormatHeader(raw)
	event, err = p.Parse(raw)
	var payloadError *replication.EventError
	if errors.As(err, &payloadError) {
		err = fmt.Errorf("%s", payloadError.Err)
	}
	return event, err
}

// ScanFile indexes a fixed-size snapshot in bounded batches. It verifies the
// published prefix and replays parser context from byte 4 before adding rows.
func ScanFile(path string, db *sql.DB, dsn string, mapping map[string]string, st *store.Store, options ScanOptions, progress ProgressFn) (result ScanResult, err error) {
	if options.History != nil {
		if err := options.History.Validate(); err != nil {
			return result, err
		}
	}
	if options.BatchRows < 0 || options.BatchBytes < 0 {
		return result, fmt.Errorf("scan batch limits must be positive")
	}
	if options.BatchRows == 0 {
		options.BatchRows = DefaultBatchRows
	}
	if options.BatchBytes == 0 {
		options.BatchBytes = DefaultBatchBytes
	}
	file, err := os.Open(path)
	if err != nil {
		return result, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return result, err
	}
	if !info.Mode().IsRegular() || info.Size() < 4 {
		return result, fmt.Errorf("binlog must be a regular file with a complete magic header")
	}
	size := info.Size()
	result.ObservedSize = size
	magic := make([]byte, 4)
	if _, err := file.ReadAt(magic, 0); err != nil {
		return result, err
	}
	if !bytes.Equal(magic, replication.BinLogFileHeader) {
		return result, fmt.Errorf("invalid binlog magic header")
	}
	w, err := st.BeginFileScan(options.SourceID, filepath.Base(path), options.Clear)
	if err != nil {
		return result, err
	}
	defer w.Close()
	tracker, err := w.TransactionTracker()
	if err != nil {
		return result, err
	}
	cp := w.Checkpoint()
	resume := cp.NextPos
	if resume == 0 {
		resume = 4
	} else {
		if size < cp.ObservedSize || size < resume {
			return result, fmt.Errorf("binlog was truncated; preserve the original or rescan with --clear")
		}
		digest, err := prefixHash(file, resume)
		if err != nil {
			return result, err
		}
		if digest != cp.PrefixSHA256 {
			return result, fmt.Errorf("binlog prefix changed (file replaced or rewritten); use a new source ID/index or --clear")
		}
		if size == resume {
			if err := verifySnapshot(file, path, info, size); err != nil {
				return result, err
			}
			result.NextPos, result.Unchanged, result.Pending = resume, true, resume == 4
			return result, w.Finish()
		}
	}
	result.NextPos = resume
	prefix := sha256.New()
	prefix.Write(magic)
	headerHash := fmt.Sprintf("%x", sha256.Sum256(magic))
	var start int64 = 4
	replaying := start < resume
	p, columns := newRowParser(db, dsn, mapping, func() bool { return replaying }, &historicalSelection{options.History, options.SourceID, filepath.Base(path), func() int64 { return start }})
	var batch []store.Event
	batchBytes := 0
	updated := map[string]transactions.Transaction{}
	next := int64(4)
	sawFormat := false
	flush := func() error {
		if err := verifySnapshot(file, path, info, size); err != nil {
			return err
		}

		changes := make([]transactions.Transaction, 0, len(updated))
		for _, t := range updated {
			changes = append(changes, t)
		}
		if err := w.Write(store.ScanBatch{Events: batch, Transactions: &store.TransactionBatch{State: tracker.State(), Updated: changes}, NextPos: next, ObservedSize: size,
			PrefixSHA256: hex.EncodeToString(prefix.Sum(nil)), HeaderSHA256: headerHash}); err != nil {
			return err
		}
		result.AddedEvents += len(batch)
		result.NextPos = next
		batch, batchBytes = nil, 0
		updated = map[string]transactions.Transaction{}
		if progress != nil {
			progress(filepath.Base(path), result.AddedEvents)
		}
		return nil
	}
	defer func() {
		if err != nil && options.Clear {
			result.AddedEvents, result.NextPos = 0, 0
		}
	}()
	for start < size {
		if size-start < replication.EventHeaderSize {
			result.Pending = true
			break
		}
		header := make([]byte, replication.EventHeaderSize)
		if _, err := file.ReadAt(header, start); err != nil {
			return result, err
		}
		eventSize := int64(binary.LittleEndian.Uint32(header[9:13]))
		kind := replication.EventType(header[4])
		if eventSize < replication.EventHeaderSize {
			return result, fmt.Errorf("invalid event size at offset %d", start)
		}
		if start == 4 && kind != replication.FORMAT_DESCRIPTION_EVENT {
			return result, fmt.Errorf("missing format description at offset 4")
		}
		if kind == replication.TRANSACTION_PAYLOAD_EVENT {
			return result, fmt.Errorf("compressed transaction payload is unsupported at offset %d", start)
		}
		if eventSize > size-start {
			result.Pending = true
			break
		}
		end := start + eventSize
		if start < resume && end > resume {
			return result, fmt.Errorf("checkpoint is not on a complete event boundary")
		}
		raw := make([]byte, int(eventSize))
		if _, err := file.ReadAt(raw, start); err != nil {
			return result, err
		}
		replaying = start < resume
		event, err := decodeEvent(p, raw)
		if err != nil {
			return result, fmt.Errorf("parse %s at offset %d: %w", filepath.Base(path), start, err)
		}
		if kind == replication.FORMAT_DESCRIPTION_EVENT {
			if sawFormat || start != 4 {
				return result, fmt.Errorf("unexpected format description at offset %d", start)
			}
			sawFormat = true
			header := sha256.New()
			header.Write(magic)
			header.Write(raw)
			headerHash = hex.EncodeToString(header.Sum(nil))
		}
		var parsed []store.Event
		rowBytes := 0
		if !replaying {
			if rows, ok := event.Event.(*replication.RowsEvent); ok {
				resolved, err := columns(rows)
				if err != nil {
					return result, err
				}
				parsed, err = rowsToEvents(filepath.Base(path), start, event, resolved)
				if err != nil {
					return result, fmt.Errorf("rows at offset %d: %w", start, err)
				}
				for _, e := range parsed {
					rowBytes += len(e.BeforeJSON) + len(e.AfterJSON) + len(e.PKValue) + len(e.SchemaName) + len(e.TableName) + 128
				}
				// Checkpoint the preceding complete event before a row event
				// that would exceed the batch limit. One event is never split.
				if len(batch) > 0 && (len(batch)+len(parsed) > options.BatchRows || batchBytes+rowBytes > options.BatchBytes) {
					if err := flush(); err != nil {
						return result, err
					}
				}
			}
		}

		if !replaying {
			observation, err := tracker.Feed(transactions.Position{File: filepath.Base(path), Pos: start}, event, int64(len(parsed)))
			if err != nil {
				return result, fmt.Errorf("transaction at offset %d: %w", start, err)
			}
			if observation.Assignment != nil {
				for i := range parsed {
					parsed[i].TransactionID = observation.Assignment.TransactionID
					parsed[i].TransactionOrdinal = observation.Assignment.FirstOrdinal + int64(i)
				}
			}
			for _, t := range observation.Closed {
				updated[t.ID] = t
			}
			if t := tracker.State().Active; t != nil {
				updated[t.ID] = *t
			}
		}
		prefix.Write(raw)
		next = end
		if end == resume && cp.NextPos > 0 {
			if hex.EncodeToString(prefix.Sum(nil)) != cp.PrefixSHA256 || headerHash != cp.HeaderSHA256 {
				return result, fmt.Errorf("indexed prefix changed while restoring parser context")
			}
		}
		if !replaying {
			batch = append(batch, parsed...)
			batchBytes += rowBytes + int(eventSize)
			if len(batch) >= options.BatchRows || len(updated) >= options.BatchRows || batchBytes >= options.BatchBytes {
				if err := flush(); err != nil {
					return result, err
				}
			}
		}
		start = end
	}
	if start < resume {
		return result, fmt.Errorf("checkpoint lies beyond the complete file prefix")
	}
	if !sawFormat {
		result.Pending = true
	}
	if result.Pending && options.Clear {
		return result, fmt.Errorf("--clear requires a complete snapshot; retry after the trailing event is complete")
	}
	// Re-read the final consumed prefix to detect in-place edits during parsing.
	digest, err := prefixHash(file, next)
	if err != nil {
		return result, err
	}
	if digest != hex.EncodeToString(prefix.Sum(nil)) {
		return result, fmt.Errorf("binlog prefix changed during scan; preserve the source and rescan")
	}
	if err := flush(); err != nil {
		return result, err
	}
	if err := w.Finish(); err != nil {
		return result, err
	}
	result.Unchanged = cp.NextPos > 0 && result.AddedEvents == 0 && result.NextPos == cp.NextPos && size == cp.ObservedSize
	return result, nil
}
