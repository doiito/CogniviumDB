package cogniviumdb

import "math"

func parseRetentionTerminal(body []byte, operation RetentionTerminalKind, expected []uint64) (*RetentionTerminalHTTPResponse, error) {
	if len(body) > 8192 {
		return nil, retentionProtocol()
	}
	value, err := decodeExactJSON(body)
	if err != nil {
		return nil, err
	}
	m, err := retentionObject(value, nil, nil, nil, []string{"receipt", "physical_progress"})
	if err != nil {
		return nil, err
	}
	r, err := retentionObject(m["receipt"], []string{"commit_seq"}, nil, []string{"idempotent_replay"}, []string{"operation", "generations", "state", "trace_id"})
	if err != nil {
		return nil, err
	}
	set, ok := r["generations"].([]any)
	if !ok || len(set) != len(expected) {
		return nil, retentionProtocol()
	}
	generations := make([]uint64, len(set))
	for i, value := range set {
		var ok bool
		generations[i], ok = value.(uint64)
		if !ok || generations[i] != expected[i] {
			return nil, retentionProtocol()
		}
	}
	trace, ok := r["trace_id"].(string)
	replay := r["idempotent_replay"].(bool)
	if !ok || !validRetentionTrace(trace) || r["operation"] != string(operation) || r["state"] != "reclaimed" || r["commit_seq"].(uint64) == 0 || replay == (m["physical_progress"] != nil) {
		return nil, retentionProtocol()
	}
	var progress *RetentionTerminalProgress
	if m["physical_progress"] != nil {
		p, err := retentionObject(m["physical_progress"], []string{"quarantined", "quarantined_bytes", "physical_pending"}, nil, nil, nil)
		if err != nil {
			return nil, err
		}
		q, b, pending := p["quarantined"].(uint64), p["quarantined_bytes"].(uint64), p["physical_pending"].(uint64)
		if q > math.MaxUint64-pending || q+pending > uint64(len(set)) || operation == RetentionReclaimRetired && q+pending != uint64(len(set)) || q == 0 && b != 0 {
			return nil, retentionProtocol()
		}
		progress = &RetentionTerminalProgress{Quarantined: q, QuarantinedBytes: b, PhysicalPending: pending}
	}
	return &RetentionTerminalHTTPResponse{Receipt: RetentionTerminalResponse{Operation: operation, Generations: generations, State: RetentionReclaimed, CommitSeq: r["commit_seq"].(uint64), TraceID: trace, IdempotentReplay: replay}, PhysicalProgress: progress}, nil
}
