package executor

import "fmt"

// EventResult is derived from final group outcomes. Staged work is never
// reported as committed until the source group's COMMIT succeeded.
type EventResult struct {
	TransactionID string `json:"transaction_id"`
	EventID       int64  `json:"event_id"`
	Ordinal       int64  `json:"ordinal"`
	Status        string `json:"status"`
	Reason        string `json:"reason,omitempty"`
}

// VisitResults streams event outcomes without buffering another event array.
// Unattempted groups/entries are included as not_run.
func VisitResults(groups []Group, report Report, reverse bool, visit func(EventResult) error) error {
	if visit == nil {
		return fmt.Errorf("result visitor is required")
	}
	results := make(map[string]GroupResult, len(report.Groups))
	for _, r := range report.Groups {
		results[r.TransactionID] = r
	}
	for n := 0; n < len(groups); n++ {
		j := n
		if reverse {
			j = len(groups) - 1 - n
		}
		g := groups[j]
		r, attempted := results[g.Transaction.ID]
		for n := 0; n < g.Count; n++ {
			i := n
			if reverse {
				i = g.Count - 1 - n
			}
			e, err := g.EntryAt(i)
			if err != nil {
				return fmt.Errorf("cannot read immutable result selection")
			}
			out := EventResult{TransactionID: g.Transaction.ID, EventID: e.Event.ID, Ordinal: e.Ordinal, Status: "not_run"}
			if attempted {
				if r.Status == "committed" {
					out.Status = "committed"
				} else if n < r.Staged {
					out.Status = r.Status
				}
				if r.FailedEventID == e.Event.ID {
					out.Status = r.Status
					out.Reason = r.Reason
				}
			}
			if err := visit(out); err != nil {
				return err
			}
		}
	}
	return nil
}
