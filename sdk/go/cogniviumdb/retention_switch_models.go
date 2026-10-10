package cogniviumdb

// RetentionSwitchLimits are finite server work budgets, not transport timeouts.
type RetentionSwitchLimits struct {
	DeadlineMs                int    `json:"deadline_ms"`
	MaximumCandidates         uint64 `json:"maximum_candidates"`
	MaximumLogicalIOBytes     uint64 `json:"maximum_logical_io_bytes"`
	MaximumDeviceIOBytes      uint64 `json:"maximum_device_io_bytes"`
	MaximumMetadataOperations uint64 `json:"maximum_metadata_operations"`
	MaximumTailCommits        int    `json:"maximum_tail_commits"`
}

func DefaultRetentionSwitchLimits() RetentionSwitchLimits {
	return RetentionSwitchLimits{DeadlineMs: 30000, MaximumCandidates: 10000000,
		MaximumLogicalIOBytes: 128 << 30, MaximumDeviceIOBytes: 256 << 30,
		MaximumMetadataOperations: 1000000, MaximumTailCommits: 64}
}

// RetentionSwitchRequest must be constructed explicitly, even for a null CAS.
// Its zero value is invalid. Limits can be adjusted before starting the call.
type RetentionSwitchRequest struct {
	expectedActive *uint64
	explicitCAS    bool
	Limits         RetentionSwitchLimits
}

// NewRetentionSwitchRequest copies the caller's CAS. Nil explicitly requests
// first activation; it is never valid for rollback.
func NewRetentionSwitchRequest(expectedActive *uint64) RetentionSwitchRequest {
	request := RetentionSwitchRequest{explicitCAS: true, Limits: DefaultRetentionSwitchLimits()}
	if expectedActive != nil {
		value := *expectedActive
		request.expectedActive = &value
	}
	return request
}

// ExpectedActive returns a copy, never a mutable alias to the command's CAS.
func (request RetentionSwitchRequest) ExpectedActive() *uint64 {
	if request.expectedActive == nil {
		return nil
	}
	value := *request.expectedActive
	return &value
}
