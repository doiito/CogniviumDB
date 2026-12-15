package cogniviumdb

import (
	"encoding/json"
	"reflect"
)

type retentionPlanCursor struct {
	cursor map[string]any
	head   uint64
	wire   map[string]any
}

func parseRetentionPlanToken(value any) (*retentionPlanCursor, error) {
	m, err := retentionObject(value, []string{"observed_head"}, nil, nil, []string{"cursor"})
	if err != nil {
		return nil, err
	}
	cursor, err := retentionToken(m["cursor"])
	if err != nil || cursor["state"] != nil {
		return nil, retentionProtocol()
	}
	encoded, err := json.Marshal(m)
	if err != nil || len(encoded) > 512 {
		return nil, retentionProtocol()
	}
	return &retentionPlanCursor{cursor: cursor, head: m["observed_head"].(uint64), wire: m}, nil
}
func retentionPlanSnapshot(request *RetentionReclamationPlanRequest) (RetentionReclamationPlanRequest, *retentionPlanCursor, error) {
	invalid := func() (RetentionReclamationPlanRequest, *retentionPlanCursor, error) {
		return RetentionReclamationPlanRequest{}, nil, invalidRequest("explicit bounded reclamation policy required")
	}
	if request == nil {
		return invalid()
	}
	snapshot := *request
	if snapshot.Operation != RetentionReclaimRetired && snapshot.Operation != RetentionDiscardFailed || snapshot.MinimumRetiredCommits == 0 ||
		snapshot.Operation == RetentionDiscardFailed && snapshot.MinimumRetiredCommits != 1 || snapshot.Limit < 1 || snapshot.Limit > 256 ||
		snapshot.MaximumExamined < 1 || snapshot.MaximumExamined > 4096 || snapshot.MaximumOutputBytes < 4096 || snapshot.MaximumOutputBytes > 131072 || snapshot.Limits.validate() != nil {
		return invalid()
	}
	var old *retentionPlanCursor
	if snapshot.Continuation != nil {
		text := *snapshot.Continuation
		snapshot.Continuation = &text
		if len(text) < 1 || len(text) > 512 {
			return invalid()
		}
		value, err := decodeExactJSON([]byte(text))
		if err != nil {
			return invalid()
		}
		old, err = parseRetentionPlanToken(value)
		if err != nil {
			return invalid()
		}
	}
	return snapshot, old, nil
}
func parseRetentionPlan(body []byte, request RetentionReclamationPlanRequest, old *retentionPlanCursor) (*RetentionReclamationPlanResponse, error) {
	if len(body) > request.MaximumOutputBytes {
		return nil, retentionProtocol()
	}
	value, err := decodeExactJSON(body)
	if err != nil {
		return nil, err
	}
	m, err := retentionObject(value, []string{"revision", "observed_head", "minimum_retired_commits", "examined"}, nil, nil, []string{"operation", "rows", "continuation"})
	if err != nil {
		return nil, err
	}
	revision, head, grace, examined := m["revision"].(uint64), m["observed_head"].(uint64), m["minimum_retired_commits"].(uint64), m["examined"].(uint64)
	raw, ok := m["rows"].([]any)
	if !ok || m["operation"] != string(request.Operation) || grace != request.MinimumRetiredCommits || len(raw) > request.Limit || examined < uint64(len(raw)) || examined > uint64(request.MaximumExamined) || old != nil && (old.head != head || old.cursor["revision"] != revision) {
		return nil, retentionProtocol()
	}
	start := uint64(0)
	if old != nil {
		start = old.cursor["after_generation"].(uint64)
	}
	after := start
	rows := make([]RetentionReclamationPlanRow, 0, len(raw))
	expected := RetentionRetired
	if request.Operation == RetentionDiscardFailed {
		expected = RetentionFailed
	}
	for _, value := range raw {
		row, err := retentionObject(value, []string{"generation"}, []string{"retired_at", "artifact_bytes"}, nil, []string{"state", "disposition"})
		if err != nil {
			return nil, err
		}
		id := row["generation"].(uint64)
		state, ok := row["state"].(string)
		if !ok || !validRetentionState(state) || id <= after {
			return nil, retentionProtocol()
		}
		after = id
		disposition, ok := row["disposition"].(string)
		if !ok {
			return nil, retentionProtocol()
		}
		retired := nullableRetention(row, "retired_at")
		valid := disposition == string(RetentionIncompatibleLifecycle)
		if RetentionLifecycleState(state) == expected {
			valid = disposition == string(RetentionEligible) || disposition == string(RetentionBusy)
			if expected == RetentionRetired {
				if retired == nil || *retired > head {
					return nil, retentionProtocol()
				}
				if head-*retired < grace {
					valid = disposition == string(RetentionGracePending)
				}
			}
		}
		if !valid {
			return nil, retentionProtocol()
		}
		rows = append(rows, RetentionReclamationPlanRow{Generation: id, State: RetentionLifecycleState(state), RetiredAt: retired, ArtifactBytes: nullableRetention(row, "artifact_bytes"), Disposition: RetentionReclamationDisposition(disposition)})
	}
	var continuation *string
	if m["continuation"] != nil {
		next, err := parseRetentionPlanToken(m["continuation"])
		if err != nil {
			return nil, err
		}
		if examined == 0 || next.head != head || next.cursor["revision"] != revision || next.cursor["after_generation"].(uint64) < after || next.cursor["after_generation"].(uint64) <= start || old != nil && !reflect.DeepEqual(old.cursor["catalog_epoch"], next.cursor["catalog_epoch"]) {
			return nil, retentionProtocol()
		}
		encoded, _ := json.Marshal(next.wire)
		text := string(encoded)
		continuation = &text
	}
	return &RetentionReclamationPlanResponse{Operation: request.Operation, Revision: revision, ObservedHead: head, MinimumRetiredCommits: grace, Examined: int(examined), Rows: rows, Continuation: continuation}, nil
}
