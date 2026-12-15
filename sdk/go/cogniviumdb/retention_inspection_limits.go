package cogniviumdb

// RetentionInspectionLimits govern server work, independently of network timeout.
// Use DefaultRetentionInspectionLimits; a zero limit is invalid, never unlimited.
type RetentionInspectionLimits struct {
	DeadlineMs                int    `json:"deadline_ms"`
	MaximumCandidates         uint64 `json:"maximum_candidates"`
	MaximumLogicalIOBytes     uint64 `json:"maximum_logical_io_bytes"`
	MaximumDeviceIOBytes      uint64 `json:"maximum_device_io_bytes"`
	MaximumMetadataOperations uint64 `json:"maximum_metadata_operations"`
}

func DefaultRetentionInspectionLimits() RetentionInspectionLimits {
	return RetentionInspectionLimits{DeadlineMs: 30000, MaximumCandidates: 10000000,
		MaximumLogicalIOBytes: 128 << 30, MaximumDeviceIOBytes: 256 << 30,
		MaximumMetadataOperations: 1000000}
}
func (limits RetentionInspectionLimits) validate() error {
	if limits.DeadlineMs < 1 || limits.DeadlineMs > 604800000 || limits.MaximumCandidates == 0 ||
		limits.MaximumLogicalIOBytes == 0 || limits.MaximumDeviceIOBytes == 0 || limits.MaximumMetadataOperations == 0 {
		return invalidRequest("bounded nonzero retention inspection limits required")
	}
	return nil
}
