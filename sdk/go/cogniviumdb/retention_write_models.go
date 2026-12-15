package cogniviumdb

import "fmt"

// OptionsJSON is original provider JSON, not a string-valued HTTP options field.
type RetentionRegisterRequest struct {
	Provider    string
	OptionsJSON string
	DeadlineMs  int
}

func DefaultRetentionRegisterRequest(provider, optionsJSON string) RetentionRegisterRequest {
	return RetentionRegisterRequest{Provider: provider, OptionsJSON: optionsJSON, DeadlineMs: 1000}
}
func (request RetentionRegisterRequest) String() string {
	return fmt.Sprintf("RetentionRegisterRequest{Provider:%q OptionsJSON:[REDACTED] DeadlineMs:%d}", request.Provider, request.DeadlineMs)
}
func (request RetentionRegisterRequest) GoString() string { return request.String() }

type RetentionBuildRequest struct {
	DeadlineMs                  int    `json:"deadline_ms"`
	MaximumWorkspaceBytes       uint64 `json:"maximum_workspace_bytes"`
	MaximumExternalScratchBytes uint64 `json:"maximum_external_scratch_bytes"`
	MaximumCombinedDeviceBytes  uint64 `json:"maximum_combined_device_bytes"`
	MaximumOperationMemoryBytes uint64 `json:"maximum_operation_memory_bytes"`
	MaximumCandidates           uint64 `json:"maximum_candidates"`
	MaximumLogicalIOBytes       uint64 `json:"maximum_logical_io_bytes"`
	MaximumDeviceIOBytes        uint64 `json:"maximum_device_io_bytes"`
	MaximumMetadataOperations   uint64 `json:"maximum_metadata_operations"`
}

func DefaultRetentionBuildRequest() RetentionBuildRequest {
	return RetentionBuildRequest{DeadlineMs: 3600000, MaximumWorkspaceBytes: 64 << 30,
		MaximumExternalScratchBytes: 64 << 30, MaximumCombinedDeviceBytes: 128 << 30,
		MaximumOperationMemoryBytes: 512 << 20, MaximumCandidates: 10000000,
		MaximumLogicalIOBytes: 128 << 30, MaximumDeviceIOBytes: 256 << 30, MaximumMetadataOperations: 1000000}
}

type RetentionFailRequest struct {
	FailureCode string `json:"failure_code"`
	DeadlineMs  int    `json:"deadline_ms"`
}

func DefaultRetentionFailRequest(code string) RetentionFailRequest {
	return RetentionFailRequest{FailureCode: code, DeadlineMs: 1000}
}

type RetentionWriteResponse struct {
	Generation       uint64
	State            RetentionLifecycleState
	CommitSeq        uint64
	TraceID          string
	IdempotentReplay bool
}
type RetentionBuildIOProgress struct {
	AdmittedDataBytes           uint64
	DataOperations              uint64
	CompletedDataBytes          uint64
	CompletedReadBytes          uint64
	CompletedWriteBytes         uint64
	CompletedUnclassifiedBytes  uint64
	MetadataOperations          uint64
	BootstrapMetadataOperations uint64
	FailedOperations            uint64
	CancelledOperations         uint64
}
type RetentionBuildProgress struct {
	Version                   uint64
	RecoveredPublicationBytes uint64
	IO                        *RetentionBuildIOProgress
	RemainingCandidates       *uint64
	RemainingLogicalIOBytes   *uint64
}
