package cogniviumdb

// RetentionScrubRequest requests a fresh physical check of the immutable base.
// Copy before a call; callers must not modify a request concurrently with a call.
type RetentionScrubRequest struct {
	Limits RetentionInspectionLimits `json:"limits"`
}

func DefaultRetentionScrubRequest() RetentionScrubRequest {
	return RetentionScrubRequest{Limits: DefaultRetentionInspectionLimits()}
}

// RetentionScrubResponse is a complete base proof, not whole-database health.
type RetentionScrubResponse struct {
	Generation               uint64                  `json:"generation"`
	State                    RetentionLifecycleState `json:"state"`
	BaseSeq                  uint64                  `json:"base_seq"`
	CatalogRevision          uint64                  `json:"catalog_revision"`
	Scope                    string                  `json:"scope"`
	FullArtifact             bool                    `json:"full_artifact"`
	CheckedArtifacts         uint64                  `json:"checked_artifacts"`
	CheckedDependencies      uint64                  `json:"checked_dependencies"`
	CheckedPages             uint64                  `json:"checked_pages"`
	CheckedBytes             uint64                  `json:"checked_bytes"`
	ExaminedCandidates       uint64                  `json:"examined_candidates"`
	LogicalIOBytes           uint64                  `json:"logical_io_bytes"`
	DeviceReadBytes          uint64                  `json:"device_read_bytes"`
	DeviceWriteBytes         uint64                  `json:"device_write_bytes"`
	DeviceMetadataOperations uint64                  `json:"device_metadata_operations"`
}
