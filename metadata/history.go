package metadata

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
)

type Position struct {
	File string `json:"file"`
	Pos  int64  `json:"pos"`
}

type HistoryEntry struct {
	SourceID string   `json:"source_id"`
	Schema   string   `json:"schema"`
	Table    string   `json:"table"`
	From     Position `json:"from"`
	To       Position `json:"to"` // Exclusive physical row-event start position.
	Snapshot Snapshot `json:"snapshot"`
}

// History is read-only after validation/loading and can be shared by workers.
type History struct {
	Version int            `json:"version"`
	Entries []HistoryEntry `json:"entries"`
}

func sequence(p Position) (string, uint64, error) {
	i := strings.LastIndexByte(p.File, '.')
	if i < 1 || p.Pos < 4 {
		return "", 0, fmt.Errorf("invalid historical file/position")
	}
	suffix := p.File[i+1:]
	for _, ch := range suffix {
		if ch < '0' || ch > '9' {
			return "", 0, fmt.Errorf("invalid historical filename")
		}
	}
	n, err := strconv.ParseUint(suffix, 10, 63)
	if err != nil || strings.ContainsAny(p.File, "/\\") {
		return "", 0, fmt.Errorf("invalid historical filename")
	}
	return p.File[:i], n, nil
}

func compare(a, b Position) (int, error) {
	p, x, err := sequence(a)
	if err != nil {
		return 0, err
	}
	q, y, err := sequence(b)
	if err != nil {
		return 0, err
	}
	if p != q {
		return 0, fmt.Errorf("historical positions use different binlog prefixes")
	}
	if x < y || (x == y && a.Pos < b.Pos) {
		return -1, nil
	}
	if x == y && a.Pos == b.Pos {
		return 0, nil
	}
	return 1, nil
}

func LoadHistory(path string) (*History, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open historical metadata: %w", err)
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 8*1024*1024+1))
	if err != nil || len(raw) > 8*1024*1024 {
		return nil, fmt.Errorf("historical metadata exceeds 8 MiB or cannot be read")
	}
	var history History
	if err := StrictJSON(raw, &history); err != nil {
		return nil, err
	}
	if err := history.Validate(); err != nil {
		return nil, err
	}

	// DecodeSnapshot also checks that false/empty column fields were explicitly
	// declared; unmarshalling alone would silently turn missing flags into false.
	var envelope struct {
		Entries []struct {
			Snapshot json.RawMessage `json:"snapshot"`
		} `json:"entries"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, err
	}
	for i, e := range envelope.Entries {
		s, err := DecodeSnapshot(string(e.Snapshot))
		if err != nil {
			return nil, fmt.Errorf("historical entry %d: %w", i, err)
		}
		history.Entries[i].Snapshot = s
	}
	return &history, nil
}

func (h *History) Validate() error {
	if h.Version != 1 || len(h.Entries) == 0 || len(h.Entries) > 256 {
		return fmt.Errorf("historical metadata requires version 1 and 1–256 entries")
	}
	for i, e := range h.Entries {
		if e.SourceID == "" || e.Schema == "" || e.Table == "" {
			return fmt.Errorf("historical entry %d identity is incomplete", i)
		}
		// Re-encode and validate each explicitly supplied snapshot separately below.
		if err := e.Snapshot.Validate(); err != nil {
			return fmt.Errorf("historical entry %d: %w", i, err)
		}
		n, err := compare(e.From, e.To)
		if err != nil || n >= 0 {
			return fmt.Errorf("historical entry %d has an invalid range", i)
		}
		for j := 0; j < i; j++ {
			other := h.Entries[j]
			if other.SourceID != e.SourceID || other.Schema != e.Schema || other.Table != e.Table {
				continue
			}
			a, errA := compare(e.From, other.To)
			b, errB := compare(other.From, e.To)
			if errA == nil && errB == nil && a < 0 && b < 0 {
				return fmt.Errorf("historical entries %d and %d overlap", j, i)
			}
		}
	}
	return nil
}

func (h *History) Lookup(source, schema, table, file string, pos int64) (*Snapshot, error) {
	p := Position{file, pos}
	for i := range h.Entries {
		e := &h.Entries[i]
		if e.SourceID != source || e.Schema != schema || e.Table != table {
			continue
		}
		a, errA := compare(e.From, p)
		b, errB := compare(p, e.To)
		if errA == nil && errB == nil && a <= 0 && b < 0 {
			return &e.Snapshot, nil
		}
	}
	return nil, fmt.Errorf("historical metadata does not cover %s.%s at %s:%d for source %s", schema, table, file, pos, source)
}
