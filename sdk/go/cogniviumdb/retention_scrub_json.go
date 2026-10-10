package cogniviumdb

import "encoding/json"

// MarshalJSON validates the entire finite request; no implicit key or cached proof.
func (request RetentionScrubRequest) MarshalJSON() ([]byte, error) {
	if err := request.Limits.validate(); err != nil {
		return nil, err
	}
	type wire RetentionScrubRequest
	return json.Marshal(wire(request))
}

// UnmarshalJSON accepts only the complete closed persisted shape. A failed decode
// leaves the receiver untouched, including when keys are escaped duplicates.
func (request *RetentionScrubRequest) UnmarshalJSON(body []byte) error {
	invalid := func() error { return invalidRequest("invalid bounded persisted retention scrub request") }
	if request == nil || len(body) > 4096 {
		return invalid()
	}
	value, err := decodeExactJSON(body)
	if err != nil {
		return invalid()
	}
	root, err := retentionObject(value, nil, nil, nil, []string{"limits"})
	if err != nil {
		return invalid()
	}
	limits, err := retentionObject(root["limits"], []string{"deadline_ms", "maximum_candidates", "maximum_logical_io_bytes",
		"maximum_device_io_bytes", "maximum_metadata_operations"}, nil, nil, nil)
	if err != nil || limits["deadline_ms"].(uint64) > 604800000 {
		return invalid()
	}
	snapshot := RetentionScrubRequest{Limits: RetentionInspectionLimits{
		DeadlineMs: int(limits["deadline_ms"].(uint64)), MaximumCandidates: limits["maximum_candidates"].(uint64),
		MaximumLogicalIOBytes: limits["maximum_logical_io_bytes"].(uint64), MaximumDeviceIOBytes: limits["maximum_device_io_bytes"].(uint64),
		MaximumMetadataOperations: limits["maximum_metadata_operations"].(uint64)}}
	if err := snapshot.Limits.validate(); err != nil {
		return invalid()
	}
	*request = snapshot
	return nil
}
