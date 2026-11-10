package executor_test

import (
	"reflect"
	"testing"

	"binlog-explorer/executor"
)

func TestEventResultsReflectCommitRollbackUnknownAndUnattemptedGroups(t *testing.T) {
	first := group(t, 4, update(1, "10", "20"), update(2, "20", "30"))
	later := group(t, 100, update(3, "30", "40"))
	groups := []executor.Group{first, later}
	for _, status := range []string{"committed", "rolled_back", "unknown"} {
		result := executor.GroupResult{TransactionID: first.Transaction.ID, Status: status, Staged: 1, FailedEventID: 2, Reason: "conflict"}
		if status == "committed" {
			result.Staged = 2
			result.FailedEventID = 0
			result.Reason = ""
		}
		report := executor.Report{Groups: []executor.GroupResult{result}}
		var results []executor.EventResult
		if err := executor.VisitResults(groups, report, false, func(r executor.EventResult) error { results = append(results, r); return nil }); err != nil {
			t.Fatal(err)
		}
		if len(results) != 3 || results[0].Status != status || results[1].Status != status || results[2].Status != "not_run" || (status != "committed" && results[1].Reason != "conflict") {
			t.Fatalf("results: %+v", results)
		}
		var ids []int64
		if err := executor.VisitResults(groups, report, true, func(r executor.EventResult) error { ids = append(ids, r.EventID); return nil }); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(ids, []int64{3, 2, 1}) {
			t.Fatalf("reverse results: %v", ids)
		}
	}
}
