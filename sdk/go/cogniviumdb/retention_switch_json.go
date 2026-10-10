package cogniviumdb

import "encoding/json"

func validateRetentionSwitchSnapshot(request RetentionSwitchRequest) error {
	limits := request.Limits
	if !request.explicitCAS || request.expectedActive != nil && *request.expectedActive == 0 ||
		limits.DeadlineMs < 1 || limits.DeadlineMs > 604800000 || limits.MaximumTailCommits < 1 || limits.MaximumTailCommits > 64 ||
		limits.MaximumCandidates == 0 || limits.MaximumLogicalIOBytes == 0 || limits.MaximumDeviceIOBytes == 0 || limits.MaximumMetadataOperations == 0 {
		return invalidRequest("explicit retention CAS and bounded limits required")
	}
	return nil
}

// MarshalJSON preserves the entire explicit request for caller-controlled replay.
func (request RetentionSwitchRequest) MarshalJSON() ([]byte, error) {
	if err := validateRetentionSwitchSnapshot(request); err != nil {
		return nil, err
	}
	return json.Marshal(struct {
		ExpectedActive *uint64               `json:"expected_active"`
		Limits         RetentionSwitchLimits `json:"limits"`
	}{request.ExpectedActive(), request.Limits})
}

// UnmarshalJSON requires the closed persisted shape. Failure leaves the receiver
// unchanged; it cannot silently turn omitted CAS into first activation.
func (request *RetentionSwitchRequest) UnmarshalJSON(body []byte) error {
	invalid := func() error { return invalidRequest("invalid bounded persisted retention switch request") }
	if request == nil || len(body) > 4096 {
		return invalid()
	}
	value, err := decodeExactJSON(body)
	if err != nil {
		return invalid()
	}
	root, err := retentionObject(value, nil, []string{"expected_active"}, nil, []string{"limits"})
	if err != nil {
		return invalid()
	}
	limits, err := retentionObject(root["limits"], []string{"deadline_ms", "maximum_candidates", "maximum_logical_io_bytes",
		"maximum_device_io_bytes", "maximum_metadata_operations", "maximum_tail_commits"}, nil, nil, nil)
	if err != nil {
		return invalid()
	}
	deadline, tail := limits["deadline_ms"].(uint64), limits["maximum_tail_commits"].(uint64)
	if deadline > 604800000 || tail > 64 {
		return invalid()
	}
	snapshot := NewRetentionSwitchRequest(nullableRetention(root, "expected_active"))
	snapshot.Limits = RetentionSwitchLimits{DeadlineMs: int(deadline), MaximumTailCommits: int(tail),
		MaximumCandidates: limits["maximum_candidates"].(uint64), MaximumLogicalIOBytes: limits["maximum_logical_io_bytes"].(uint64),
		MaximumDeviceIOBytes: limits["maximum_device_io_bytes"].(uint64), MaximumMetadataOperations: limits["maximum_metadata_operations"].(uint64)}
	if err := validateRetentionSwitchSnapshot(snapshot); err != nil {
		return invalid()
	}
	*request = snapshot
	return nil
}
