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
	limits := DefaultRetentionInspectionLimits()
	return RetentionSwitchLimits{DeadlineMs: limits.DeadlineMs, MaximumCandidates: limits.MaximumCandidates,
		MaximumLogicalIOBytes: limits.MaximumLogicalIOBytes, MaximumDeviceIOBytes: limits.MaximumDeviceIOBytes,
		MaximumMetadataOperations: limits.MaximumMetadataOperations, MaximumTailCommits: 64}
}

func (limits RetentionSwitchLimits) inspection() RetentionInspectionLimits {
	return RetentionInspectionLimits{DeadlineMs: limits.DeadlineMs, MaximumCandidates: limits.MaximumCandidates,
		MaximumLogicalIOBytes: limits.MaximumLogicalIOBytes, MaximumDeviceIOBytes: limits.MaximumDeviceIOBytes,
		MaximumMetadataOperations: limits.MaximumMetadataOperations}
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
