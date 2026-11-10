package transactions_test

import (
	"encoding/binary"
	"encoding/json"
	"strings"
	"testing"

	"binlog-explorer/transactions"
	"github.com/go-mysql-org/go-mysql/replication"
)

func packet(kind replication.EventType, value replication.Event) *replication.BinlogEvent {
	return &replication.BinlogEvent{Header: &replication.EventHeader{EventType: kind, EventSize: 19, Timestamp: 1794268800}, Event: value}
}

func queryPacket(t *testing.T, query string) *replication.BinlogEvent {
	t.Helper()
	body := make([]byte, 14)
	body = append(body, []byte(query)...)
	var q replication.QueryEvent
	if err := q.Decode(body); err != nil {
		t.Fatal(err)
	}
	return packet(replication.QUERY_EVENT, &q)
}

func tracker(t *testing.T) *transactions.Tracker {
	t.Helper()
	tr, err := transactions.New("source")
	if err != nil {
		t.Fatal(err)
	}
	return tr
}
func feed(t *testing.T, tr *transactions.Tracker, file string, pos int64, event *replication.BinlogEvent, count int64) transactions.Observation {
	t.Helper()
	out, err := tr.Feed(transactions.Position{File: file, Pos: pos}, event, count)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestBeginRowsXIDAndCheckpointResumeAcrossRotation(t *testing.T) {
	tr := tracker(t)
	feed(t, tr, "mysql-bin.000001", 4, queryPacket(t, "BEGIN"), 0)
	first := feed(t, tr, "mysql-bin.000001", 23, packet(replication.UPDATE_ROWS_EVENTv2, &replication.RowsEvent{}), 2)
	if first.Assignment == nil || first.Assignment.Count != 2 || first.Assignment.FirstOrdinal != 0 {
		t.Fatal("UPDATE logical pair count lost")
	}
	feed(t, tr, "mysql-bin.000001", 42, packet(replication.ROTATE_EVENT, &replication.RotateEvent{}), 0)
	state := tr.State()
	if state.Active == nil || state.Active.Status != transactions.Open {
		t.Fatal("rotation/EOF fabricated COMMIT")
	}
	raw, _ := json.Marshal(state)
	resumed, err := transactions.Restore(raw)
	if err != nil {
		t.Fatal(err)
	}
	second := feed(t, resumed, "mysql-bin.000002", 4, packet(replication.WRITE_ROWS_EVENTv2, &replication.RowsEvent{}), 1)
	if second.Assignment.TransactionID != first.Assignment.TransactionID || second.Assignment.FirstOrdinal != 2 {
		t.Fatal("rotation changed transaction identity/ordinal")
	}
	end := feed(t, resumed, "mysql-bin.000002", 23, packet(replication.XID_EVENT, &replication.XIDEvent{XID: 123}), 0)
	if len(end.Closed) != 1 || end.Closed[0].Status != transactions.Committed || end.Closed[0].RowCount != 3 || end.Closed[0].End.File != "mysql-bin.000002" || end.Closed[0].XID != "123" {
		t.Fatalf("wrong commit: %+v", end)
	}
	if resumed.State().Active != nil {
		t.Fatal("committed transaction remains active")
	}
}

func TestGTIDCommitFlagDoesNotCommitAndBeginRetainsGTIDIdentity(t *testing.T) {
	tr := tracker(t)
	gtid := &replication.GTIDEvent{SID: make([]byte, 16), GNO: 12, CommitFlag: 1}
	feed(t, tr, "binlog.000001", 4, packet(replication.GTID_EVENT, gtid), 0)
	id := tr.State().Active.ID
	if tr.State().Active.Status != transactions.Open || tr.State().Active.GTID == "" {
		t.Fatal("GTID CommitFlag fabricated a commit")
	}
	feed(t, tr, "binlog.000001", 23, queryPacket(t, "BEGIN"), 0)
	if tr.State().Active.ID != id {
		t.Fatal("BEGIN replaced GTID identity")
	}
	feed(t, tr, "binlog.000001", 42, packet(replication.WRITE_ROWS_EVENTv2, &replication.RowsEvent{}), 1)
	closed := feed(t, tr, "binlog.000001", 61, queryPacket(t, "COMMIT WORK;"), 0)
	if len(closed.Closed) != 1 || closed.Closed[0].Status != transactions.Committed {
		t.Fatal("explicit COMMIT not recorded")
	}
}

func TestMissingBeginRollbackAndUnsupportedQueries(t *testing.T) {
	tr := tracker(t)
	feed(t, tr, "binlog.000001", 4, packet(replication.WRITE_ROWS_EVENTv2, &replication.RowsEvent{}), 1)
	closed := feed(t, tr, "binlog.000001", 23, packet(replication.XID_EVENT, &replication.XIDEvent{}), 0)
	if closed.Closed[0].Status != transactions.Unknown {
		t.Fatal("missing BEGIN was treated as complete")
	}
	feed(t, tr, "binlog.000001", 42, queryPacket(t, "BEGIN"), 0)
	feed(t, tr, "binlog.000001", 61, packet(replication.WRITE_ROWS_EVENTv2, &replication.RowsEvent{}), 1)
	closed = feed(t, tr, "binlog.000001", 80, queryPacket(t, "ROLLBACK"), 0)
	if closed.Closed[0].Status != transactions.RolledBack {
		t.Fatal("ROLLBACK replayable")
	}
	for _, query := range []string{"ALTER TABLE t ADD value INT", "ROLLBACK TO SAVEPOINT x", "XA PREPARE 'x'", "CREATE USER x IDENTIFIED BY 'never-log'"} {
		tr = tracker(t)
		feed(t, tr, "binlog.000001", 4, queryPacket(t, "BEGIN"), 0)
		feed(t, tr, "binlog.000001", 23, queryPacket(t, query), 0)
		if tr.State().Active.Unsupported == "" {
			t.Fatal("unsupported SQL accepted")
		}
		raw, _ := json.Marshal(tr.State())
		if strings.Contains(string(raw), "never-log") || strings.Contains(string(raw), query) {
			t.Fatal("source SQL leaked into checkpoint")
		}
	}
}

func TestGapBackwardAndMalformedGTIDLeaveStateUnchanged(t *testing.T) {
	tr := tracker(t)
	feed(t, tr, "binlog.000001", 4, queryPacket(t, "BEGIN"), 0)
	before, _ := json.Marshal(tr.State())
	for _, p := range []transactions.Position{{File: "binlog.000003", Pos: 4}, {File: "binlog.000001", Pos: 4}} {
		if _, err := tr.Feed(p, packet(replication.XID_EVENT, &replication.XIDEvent{}), 0); err == nil {
			t.Fatal("gap/backward stream accepted")
		}
	}
	if _, err := tr.Feed(transactions.Position{File: "binlog.000001", Pos: 23}, packet(replication.GTID_EVENT, &replication.GTIDEvent{SID: []byte{1}, GNO: 1}), 0); err == nil {
		t.Fatal("malformed GTID accepted")
	}
	after, _ := json.Marshal(tr.State())
	if string(before) != string(after) {
		t.Fatal("failed event partially mutated state")
	}
	for _, raw := range []string{strings.Replace(string(before), `"version":1`, `"version":1,"version":1`, 1), strings.Replace(string(before), `"version":1`, `"version":99`, 1), string(before) + `{}`} {
		if _, err := transactions.Restore([]byte(raw)); err == nil {
			t.Fatal("invalid transaction checkpoint accepted")
		}
	}
}

func TestAnonymousGTIDAndXIDDecode(t *testing.T) {
	tr := tracker(t)
	feed(t, tr, "binlog.000001", 4, packet(replication.ANONYMOUS_GTID_EVENT, &replication.GTIDEvent{}), 0)
	feed(t, tr, "binlog.000001", 23, packet(replication.WRITE_ROWS_EVENTv2, &replication.RowsEvent{}), 1)
	var xid replication.XIDEvent
	if err := xid.Decode(binary.LittleEndian.AppendUint64(nil, 9)); err != nil {
		t.Fatal(err)
	}
	closed := feed(t, tr, "binlog.000001", 42, packet(replication.XID_EVENT, &xid), 0)
	if closed.Closed[0].GTID != "" || !closed.Closed[0].BeginKnown || closed.Closed[0].Status != transactions.Committed {
		t.Fatal("anonymous GTID boundary lost")
	}
}

func TestReplacementBoundaryAndFailedQueryNeverFabricateCommit(t *testing.T) {
	tr := tracker(t)
	feed(t, tr, "binlog.000001", 4, queryPacket(t, "BEGIN"), 0)
	feed(t, tr, "binlog.000001", 23, packet(replication.WRITE_ROWS_EVENTv2, &replication.RowsEvent{}), 1)
	out := feed(t, tr, "binlog.000001", 42, packet(replication.ANONYMOUS_GTID_EVENT, &replication.GTIDEvent{}), 0)
	if len(out.Closed) != 1 || out.Closed[0].Status != transactions.Incomplete || out.Closed[0].End.Pos != 42 {
		t.Fatal("replacement marker was included in previous transaction")
	}
	tr = tracker(t)
	feed(t, tr, "binlog.000001", 4, packet(replication.QUERY_EVENT, &replication.QueryEvent{Query: []byte("BEGIN"), ErrorCode: 1064}), 0)
	if tr.State().Active.BeginKnown || tr.State().Active.Unsupported != "statement" {
		t.Fatal("failed source BEGIN was trusted")
	}
}
