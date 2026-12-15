package cogniviumdb

type RetentionLifecycleState string

const (
	RetentionBuilding  RetentionLifecycleState = "building"
	RetentionReady     RetentionLifecycleState = "ready"
	RetentionActive    RetentionLifecycleState = "active"
	RetentionRetired   RetentionLifecycleState = "retired"
	RetentionReclaimed RetentionLifecycleState = "reclaimed"
	RetentionFailed    RetentionLifecycleState = "failed"
)

type RetentionRuntimePhase string

const (
	RetentionRuntimeUnavailable RetentionRuntimePhase = "unavailable"
	RetentionRuntimeOpening     RetentionRuntimePhase = "opening"
	RetentionRuntimeActive      RetentionRuntimePhase = "active"
	RetentionRuntimeFenced      RetentionRuntimePhase = "fenced"
)

type RetentionReadRequest struct{ DeadlineMs int }
type RetentionGenerationsRequest struct {
	State              RetentionLifecycleState
	Continuation       string
	Limit              int
	MaximumExamined    int
	MaximumOutputBytes int
	DeadlineMs         int
}

func DefaultRetentionReadRequest() RetentionReadRequest {
	return RetentionReadRequest{DeadlineMs: 1000}
}
func DefaultRetentionGenerationsRequest() RetentionGenerationsRequest {
	return RetentionGenerationsRequest{Limit: 64, MaximumExamined: 256, MaximumOutputBytes: 32768, DeadlineMs: 1000}
}

type RetentionGenerationMetadata struct {
	Generation    uint64
	State         RetentionLifecycleState
	TargetSeq     uint64
	BaseSeq       uint64
	DeltaSeq      uint64
	ArtifactBytes *uint64
	ActivatedAt   *uint64
	RetiredAt     *uint64
	ReclaimedAt   *uint64
	HasFailure    bool
}
type RetentionGenerationsResponse struct {
	Rows         []RetentionGenerationMetadata
	Revision     uint64
	Examined     int
	Continuation *string
}
type RetentionHealthResponse struct {
	CatalogRevision         uint64
	TotalGenerations        uint64
	Building                uint64
	Ready                   uint64
	Active                  uint64
	Retired                 uint64
	Reclaimed               uint64
	Failed                  uint64
	ProviderConfigBytes     uint64
	ReferencedArtifactBytes uint64
	CatalogActiveGeneration *uint64
	RuntimePhase            RetentionRuntimePhase
	RuntimeGeneration       *uint64
	RuntimeDurableHead      *uint64
	RuntimeHasError         bool
}
