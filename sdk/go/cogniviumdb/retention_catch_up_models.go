package cogniviumdb

// RetentionCatchUpRequest retains the complete initial budgets for explicit
// original-key confirmation. Do not mutate requests concurrently with a call.
type RetentionCatchUpRequest struct {
	Generation uint64                `json:"generation"`
	Limits     RetentionSwitchLimits `json:"limits"`
}

func NewRetentionCatchUpRequest(generation uint64) RetentionCatchUpRequest {
	return RetentionCatchUpRequest{Generation: generation, Limits: DefaultRetentionSwitchLimits()}
}

// Session identifies a finite remote lease, not a credential or durable cursor.
type RetentionCatchUpSessionRequest struct {
	Session string `json:"session"`
}

func (RetentionCatchUpSessionRequest) String() string {
	return "RetentionCatchUpSessionRequest{Session:[REDACTED]}"
}
func (request RetentionCatchUpSessionRequest) GoString() string { return request.String() }

// Construct explicitly, including a nil CAS for first activation. Zero is invalid.
type RetentionCatchUpSessionSwitchRequest struct {
	Session        string
	expectedActive *uint64
	explicitCAS    bool
}

func NewRetentionCatchUpSessionSwitchRequest(session string, expectedActive *uint64) RetentionCatchUpSessionSwitchRequest {
	request := RetentionCatchUpSessionSwitchRequest{Session: session, explicitCAS: true}
	if expectedActive != nil {
		value := *expectedActive
		request.expectedActive = &value
	}
	return request
}
func (request RetentionCatchUpSessionSwitchRequest) ExpectedActive() *uint64 {
	if request.expectedActive == nil {
		return nil
	}
	value := *request.expectedActive
	return &value
}
func (RetentionCatchUpSessionSwitchRequest) String() string {
	return "RetentionCatchUpSessionSwitchRequest{Session:[REDACTED]}"
}
func (request RetentionCatchUpSessionSwitchRequest) GoString() string { return request.String() }

// Complete artifact plus examined suffix; not an authentication proof or live health.
type RetentionCatchUpResponse struct {
	Generation               uint64                  `json:"generation"`
	State                    RetentionLifecycleState `json:"state"`
	BaseSeq                  uint64                  `json:"base_seq"`
	CatalogRevision          uint64                  `json:"catalog_revision"`
	ObservedHead             uint64                  `json:"observed_head"`
	FullArtifact             bool                    `json:"full_artifact"`
	CheckedArtifacts         uint64                  `json:"checked_artifacts"`
	CheckedDependencies      uint64                  `json:"checked_dependencies"`
	CheckedPages             uint64                  `json:"checked_pages"`
	CheckedBytes             uint64                  `json:"checked_bytes"`
	ExaminedCommits          uint64                  `json:"examined_commits"`
	AppliedCommits           uint64                  `json:"applied_commits"`
	AppliedMutations         uint64                  `json:"applied_mutations"`
	ExaminedCandidates       uint64                  `json:"examined_candidates"`
	LogicalIOBytes           uint64                  `json:"logical_io_bytes"`
	DeviceReadBytes          uint64                  `json:"device_read_bytes"`
	DeviceWriteBytes         uint64                  `json:"device_write_bytes"`
	DeviceMetadataOperations uint64                  `json:"device_metadata_operations"`
}
type RetentionCatchUpSessionResponse struct {
	Session     string                   `json:"session"`
	Observation RetentionCatchUpResponse `json:"observation"`
}

func (RetentionCatchUpSessionResponse) String() string {
	return "RetentionCatchUpSessionResponse{Session:[REDACTED]}"
}
func (response RetentionCatchUpSessionResponse) GoString() string { return response.String() }

type RetentionCatchUpCancelled struct {
	Released bool `json:"released"`
}
