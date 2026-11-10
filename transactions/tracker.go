// Package transactions tracks source boundaries without buffering row images.
package transactions

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"binlog-explorer/metadata"
	"github.com/go-mysql-org/go-mysql/replication"
)

const (
	Unknown    = "unknown"
	Open       = "open"
	Committed  = "committed"
	RolledBack = "rolled_back"
	Incomplete = "incomplete"
)

type Position struct {
	File string `json:"file"`
	Pos  int64  `json:"pos"`
}

func fileSequence(file string) (string, int64, error) {
	i := strings.LastIndexByte(file, '.')
	if i < 1 || (file[:i] != "mysql-bin" && file[:i] != "binlog") {
		return "", 0, fmt.Errorf("invalid transaction filename")
	}
	for _, c := range file[i+1:] {
		if c < '0' || c > '9' {
			return "", 0, fmt.Errorf("invalid transaction filename")
		}
	}
	n, err := strconv.ParseInt(file[i+1:], 10, 64)
	if err != nil || n < 0 {
		return "", 0, fmt.Errorf("invalid transaction filename")
	}
	return file[:i], n, nil
}

func Compare(a, b Position) (int, error) {
	p, x, err := fileSequence(a.File)
	if err != nil {
		return 0, err
	}
	q, y, err := fileSequence(b.File)
	if err != nil {
		return 0, err
	}
	if p != q || a.Pos < 4 || b.Pos < 4 {
		return 0, fmt.Errorf("incompatible transaction positions")
	}
	if x < y || (x == y && a.Pos < b.Pos) {
		return -1, nil
	}
	if x == y && a.Pos == b.Pos {
		return 0, nil
	}
	return 1, nil
}

type Transaction struct {
	ID          string    `json:"id"`
	SourceID    string    `json:"source_id"`
	Start       Position  `json:"start"`
	End         *Position `json:"end,omitempty"`
	GTID        string    `json:"gtid,omitempty"`
	XID         string    `json:"xid,omitempty"`
	Status      string    `json:"status"`
	BeginKnown  bool      `json:"begin_known"`
	BeginSeen   bool      `json:"begin_seen"`
	RowCount    int64     `json:"row_count"`
	Unsupported string    `json:"unsupported,omitempty"` // Safe category; never SQL.
	StartedAt   time.Time `json:"started_at"`
	EndedAt     time.Time `json:"ended_at"`
}

func identity(source string, p Position) string {
	raw, _ := json.Marshal([]any{source, p.File, p.Pos})
	hash := sha256.Sum256(raw)
	return hex.EncodeToString(hash[:])
}

func (t Transaction) Validate() error {
	if t.SourceID == "" || t.ID != identity(t.SourceID, t.Start) || t.RowCount < 0 {
		return fmt.Errorf("invalid transaction identity/count")
	}
	if _, err := Compare(t.Start, t.Start); err != nil {
		return err
	}
	if t.End != nil {
		n, err := Compare(t.Start, *t.End)
		if err != nil || n >= 0 {
			return fmt.Errorf("invalid transaction end")
		}
	}
	switch t.Status {
	case Open:
		if !t.BeginKnown || t.End != nil {
			return fmt.Errorf("invalid open transaction")
		}
	case Committed:
		if !t.BeginKnown || t.End == nil {
			return fmt.Errorf("commit without complete boundaries")
		}
	case RolledBack, Incomplete:
		if t.End == nil {
			return fmt.Errorf("closed transaction has no end")
		}
	case Unknown:
		if t.BeginKnown {
			return fmt.Errorf("unknown transaction claims a known beginning")
		}
	default:
		return fmt.Errorf("invalid transaction status")
	}
	if t.Unsupported != "" && t.Unsupported != "ddl" && t.Unsupported != "statement" && t.Unsupported != "xa" && t.Unsupported != "compressed" {
		return fmt.Errorf("invalid unsupported category")
	}
	return nil
}

type State struct {
	Version  int          `json:"version"`
	SourceID string       `json:"source_id"`
	Next     *Position    `json:"next,omitempty"`
	Active   *Transaction `json:"active,omitempty"`
}

type Assignment struct {
	TransactionID string
	FirstOrdinal  int64
	Count         int64
}
type Observation struct {
	Assignment *Assignment
	Closed     []Transaction
}
type Tracker struct{ state State }

func New(source string) (*Tracker, error) {
	if source == "" {
		return nil, fmt.Errorf("source ID is required")
	}
	return &Tracker{state: State{Version: 1, SourceID: source}}, nil
}

func copyTransaction(t *Transaction) *Transaction {
	if t == nil {
		return nil
	}
	out := *t
	if t.End != nil {
		p := *t.End
		out.End = &p
	}
	return &out
}

func (t *Tracker) State() State {
	s := t.state
	s.Active = copyTransaction(s.Active)
	if s.Next != nil {
		p := *s.Next
		s.Next = &p
	}
	return s
}

func Restore(raw []byte) (*Tracker, error) {
	if len(raw) > 16*1024 {
		return nil, fmt.Errorf("transaction checkpoint exceeds 16 KiB")
	}
	var s State
	if err := metadata.StrictJSON(raw, &s); err != nil {
		return nil, fmt.Errorf("invalid transaction checkpoint JSON")
	}
	if s.Version != 1 || s.SourceID == "" {
		return nil, fmt.Errorf("unsupported transaction checkpoint")
	}
	if s.Next != nil {
		if _, err := Compare(*s.Next, *s.Next); err != nil {
			return nil, err
		}
	}
	if s.Active != nil {
		if err := s.Active.Validate(); err != nil {
			return nil, err
		}
		if s.Active.SourceID != s.SourceID || s.Active.End != nil || (s.Active.Status != Open && s.Active.Status != Unknown) || s.Next == nil {
			return nil, fmt.Errorf("invalid active transaction checkpoint")
		}
		n, err := Compare(s.Active.Start, *s.Next)
		if err != nil || n >= 0 {
			return nil, fmt.Errorf("active transaction lies beyond checkpoint")
		}
	}
	return &Tracker{state: s}, nil
}

// EnterFile checkpoints the magic header of a successor file without inventing
// a transaction boundary. It permits pending magic-only files to resume later.
func (t *Tracker) EnterFile(file string) error {
	p := Position{File: file, Pos: 4}
	if _, err := Compare(p, p); err != nil {
		return err
	}
	if prev := t.state.Next; prev != nil {
		n, err := Compare(*prev, p)
		if err != nil || n > 0 {
			return fmt.Errorf("transaction stream moved backwards")
		}
		_, a, _ := fileSequence(prev.File)
		_, b, _ := fileSequence(file)
		if prev.File != file && (a == b || (t.state.Active != nil && b-a != 1)) {
			return fmt.Errorf("transaction continuation has a missing or replaced binlog file")
		}
	}
	t.state.Next = &p
	return nil
}

// Feed requires the complete source stream in order. rowCount is the number
// of logical changes in this RowsEvent (UPDATE pairs count once).
func (t *Tracker) Feed(p Position, event *replication.BinlogEvent, rowCount int64) (Observation, error) {
	if event == nil || event.Header == nil || event.Header.EventSize < replication.EventHeaderSize || rowCount < 0 {
		return Observation{}, fmt.Errorf("invalid transaction event")
	}
	if _, err := Compare(p, p); err != nil {
		return Observation{}, err
	}
	if p.Pos > math.MaxInt64-int64(event.Header.EventSize) {
		return Observation{}, fmt.Errorf("transaction position overflow")
	}
	if t.state.Next != nil {
		prev := *t.state.Next
		n, err := Compare(prev, p)
		if err != nil || n > 0 {
			return Observation{}, fmt.Errorf("transaction stream moved backwards")
		}
		_, a, _ := fileSequence(prev.File)
		_, b, _ := fileSequence(p.File)
		if prev.File != p.File && (a == b || (t.state.Active != nil && b-a != 1)) {
			return Observation{}, fmt.Errorf("transaction continuation has a missing or replaced binlog file")
		}
	}
	_, isRows := event.Event.(*replication.RowsEvent)
	if (isRows && rowCount == 0) || (!isRows && rowCount != 0) {
		return Observation{}, fmt.Errorf("logical row count does not match event")
	}
	// Work on a copy so malformed GTIDs/counts cannot partially advance state.
	work := &Tracker{state: t.State()}
	end := Position{p.File, p.Pos + int64(event.Header.EventSize)}
	timestamp := time.Unix(int64(event.Header.Timestamp), 0).UTC()
	out := Observation{}
	start := func(known bool, gtid string) {
		status := Unknown
		if known {
			status = Open
		}
		work.state.Active = &Transaction{ID: identity(work.state.SourceID, p), SourceID: work.state.SourceID, Start: p, GTID: gtid, Status: status, BeginKnown: known, StartedAt: timestamp}
	}
	closeTx := func(status string, xid string) {
		active := work.state.Active
		if active == nil {
			return
		}
		if status == Committed && !active.BeginKnown {
			status = Unknown
		}
		boundary := end
		if status == Incomplete {
			boundary = p
		} // The replacement marker belongs to the new group.
		active.Status, active.End, active.XID, active.EndedAt = status, &boundary, xid, timestamp
		out.Closed = append(out.Closed, *copyTransaction(active))
		work.state.Active = nil
	}
	newGTID := func(gtid string) {
		if work.state.Active != nil {
			closeTx(Incomplete, "")
		}
		start(true, gtid)
	}
	unsupported := func(kind string) {
		if work.state.Active == nil {
			start(false, "")
		}
		work.state.Active.Unsupported = kind
	}
	switch value := event.Event.(type) {
	case *replication.GTIDEvent:
		gtid := ""
		if event.Header.EventType != replication.ANONYMOUS_GTID_EVENT {
			set, err := value.GTIDNext()
			if err != nil {
				return Observation{}, fmt.Errorf("invalid source GTID")
			}
			gtid = set.String()
		}
		newGTID(gtid) // CommitFlag is not a COMMIT boundary.
	case *replication.GtidTaggedLogEvent:
		set, err := value.GTIDNext()
		if err != nil {
			return Observation{}, fmt.Errorf("invalid source GTID")
		}
		newGTID(set.String())
	case *replication.MariadbGTIDEvent:
		newGTID(value.GTID.String())
		if value.IsDDL() {
			unsupported("ddl")
		}
	case *replication.QueryEvent:
		if value.ErrorCode != 0 {
			unsupported("statement")
			break
		}
		query := strings.ToUpper(strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(string(value.Query)), ";")))
		switch query {
		case "BEGIN", "BEGIN WORK", "START TRANSACTION":
			if active := work.state.Active; active != nil && active.BeginKnown && !active.BeginSeen && active.RowCount == 0 {
				active.BeginSeen = true
			} else {
				if active != nil {
					closeTx(Incomplete, "")
				}
				start(true, "")
				work.state.Active.BeginSeen = true
			}
		case "COMMIT", "COMMIT WORK":
			closeTx(Committed, "")
		case "ROLLBACK", "ROLLBACK WORK":
			closeTx(RolledBack, "")
		default:
			fields := strings.Fields(query)
			kind := "statement"
			if len(fields) > 0 {
				switch fields[0] {
				case "ALTER", "CREATE", "DROP", "TRUNCATE", "RENAME", "GRANT", "REVOKE", "ANALYZE", "OPTIMIZE", "REPAIR":
					kind = "ddl"
				case "XA":
					kind = "xa"
				}
			}
			unsupported(kind)
		}
	case *replication.XIDEvent:
		closeTx(Committed, strconv.FormatUint(value.XID, 10))
	case *replication.RowsEvent:
		if work.state.Active == nil {
			start(false, "")
		}
		active := work.state.Active
		if active.RowCount > math.MaxInt64-rowCount {
			return Observation{}, fmt.Errorf("transaction row count overflow")
		}
		out.Assignment = &Assignment{active.ID, active.RowCount, rowCount}
		active.RowCount += rowCount
	}
	if event.Header.EventType == replication.TRANSACTION_PAYLOAD_EVENT {
		unsupported("compressed")
	}
	if event.Header.EventType == replication.XA_PREPARE_LOG_EVENT {
		unsupported("xa")
	}
	work.state.Next = &end
	t.state = work.state
	return out, nil
}
