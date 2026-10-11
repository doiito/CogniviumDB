package cogniviumdb

type RetentionTerminalKind string

const (
	RetentionReclaimRetired RetentionTerminalKind = "reclaim_retired"
	RetentionDiscardFailed  RetentionTerminalKind = "discard_failed"
)

type RetentionReclamationDisposition string

const (
	RetentionEligible              RetentionReclamationDisposition = "eligible"
	RetentionBusy                  RetentionReclamationDisposition = "busy"
	RetentionGracePending          RetentionReclamationDisposition = "grace_pending"
	RetentionIncompatibleLifecycle RetentionReclamationDisposition = "incompatible_lifecycle"
)

type RetentionReclamationPlanRequest struct {
	Operation             RetentionTerminalKind     `json:"operation"`
	MinimumRetiredCommits uint64                    `json:"minimum_retired_commits"`
	Continuation          *string                   `json:"continuation"`
	Limit                 int                       `json:"limit"`
	MaximumExamined       int                       `json:"maximum_examined"`
	MaximumOutputBytes    int                       `json:"maximum_output_bytes"`
	Limits                RetentionInspectionLimits `json:"limits"`
}

func DefaultRetentionReclamationPlanRequest(operation RetentionTerminalKind) RetentionReclamationPlanRequest {
	return RetentionReclamationPlanRequest{Operation: operation, MinimumRetiredCommits: 1, Limit: 64, MaximumExamined: 256,
		MaximumOutputBytes: 32768, Limits: DefaultRetentionInspectionLimits()}
}

type RetentionReclamationPlanRow struct {
	Generation    uint64                          `json:"generation"`
	State         RetentionLifecycleState         `json:"state"`
	RetiredAt     *uint64                         `json:"retired_at"`
	ArtifactBytes *uint64                         `json:"artifact_bytes"`
	Disposition   RetentionReclamationDisposition `json:"disposition"`
}
type RetentionReclamationPlanResponse struct {
	Operation             RetentionTerminalKind         `json:"operation"`
	Revision              uint64                        `json:"revision"`
	ObservedHead          uint64                        `json:"observed_head"`
	MinimumRetiredCommits uint64                        `json:"minimum_retired_commits"`
	Examined              int                           `json:"examined"`
	Rows                  []RetentionReclamationPlanRow `json:"rows"`
	Continuation          *string                       `json:"continuation"`
}

// Caller-owned fields; do not edit concurrently with preparation of the call.
// Methods copy the bounded slice before the first transport exchange.
type RetentionReclaimRequest struct {
	Generations             []uint64                  `json:"generations"`
	ExpectedCatalogRevision uint64                    `json:"expected_catalog_revision"`
	MinimumRetiredCommits   uint64                    `json:"minimum_retired_commits"`
	Limits                  RetentionInspectionLimits `json:"limits"`
}
type RetentionDiscardFailedRequest struct {
	Generations             []uint64                  `json:"generations"`
	ExpectedCatalogRevision uint64                    `json:"expected_catalog_revision"`
	Limits                  RetentionInspectionLimits `json:"limits"`
}

func NewRetentionReclaimRequest(generations []uint64, revision uint64) RetentionReclaimRequest {
	return RetentionReclaimRequest{Generations: generations, ExpectedCatalogRevision: revision, MinimumRetiredCommits: 1, Limits: DefaultRetentionInspectionLimits()}
}
func NewRetentionDiscardFailedRequest(generations []uint64, revision uint64) RetentionDiscardFailedRequest {
	return RetentionDiscardFailedRequest{Generations: generations, ExpectedCatalogRevision: revision, Limits: DefaultRetentionInspectionLimits()}
}

type RetentionTerminalResponse struct {
	Operation        RetentionTerminalKind   `json:"operation"`
	Generations      []uint64                `json:"generations"`
	State            RetentionLifecycleState `json:"state"`
	CommitSeq        uint64                  `json:"commit_seq"`
	TraceID          string                  `json:"trace_id"`
	IdempotentReplay bool                    `json:"idempotent_replay"`
}
type RetentionTerminalProgress struct {
	Quarantined      uint64 `json:"quarantined"`
	QuarantinedBytes uint64 `json:"quarantined_bytes"`
	PhysicalPending  uint64 `json:"physical_pending"`
}
type RetentionTerminalHTTPResponse struct {
	Receipt          RetentionTerminalResponse  `json:"receipt"`
	PhysicalProgress *RetentionTerminalProgress `json:"physical_progress"`
}
