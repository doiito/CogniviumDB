/** Provider options remain original JSON; resource limits must be exact bigint. */
export interface RetentionRegisterRequest {
  readonly provider: string;
  readonly optionsJson: string;
  readonly deadlineMs?: number;
}
export interface RetentionBuildRequest {
  readonly deadlineMs?: number;
  readonly maximumWorkspaceBytes?: bigint;
  readonly maximumExternalScratchBytes?: bigint;
  readonly maximumCombinedDeviceBytes?: bigint;
  readonly maximumOperationMemoryBytes?: bigint;
  readonly maximumCandidates?: bigint;
  readonly maximumLogicalIoBytes?: bigint;
  readonly maximumDeviceIoBytes?: bigint;
  readonly maximumMetadataOperations?: bigint;
}
export interface RetentionFailRequest {
  readonly failureCode: string;
  readonly deadlineMs?: number;
}
export interface RetentionWriteResponse {
  readonly generation: bigint;
  readonly state: "building" | "ready" | "failed" | "active";
  readonly commitSeq: bigint;
  readonly traceId: string;
  readonly idempotentReplay: boolean;
}
export interface RetentionSwitchLimits {
  readonly deadlineMs?: number;
  readonly maximumCandidates?: bigint;
  readonly maximumLogicalIoBytes?: bigint;
  readonly maximumDeviceIoBytes?: bigint;
  readonly maximumMetadataOperations?: bigint;
  readonly maximumTailCommits?: number;
}
export interface RetentionSwitchRequest {
  readonly expectedActive: bigint | string | number | null;
  readonly limits?: RetentionSwitchLimits;
}
export interface RetentionBuildIoProgress {
  readonly admittedDataBytes: bigint;
  readonly dataOperations: bigint;
  readonly completedDataBytes: bigint;
  readonly completedReadBytes: bigint;
  readonly completedWriteBytes: bigint;
  readonly completedUnclassifiedBytes: bigint;
  readonly metadataOperations: bigint;
  readonly bootstrapMetadataOperations: bigint;
  readonly failedOperations: bigint;
  readonly cancelledOperations: bigint;
}
export interface RetentionBuildProgress {
  readonly version: 1;
  readonly recoveredPublicationBytes: bigint;
  readonly io: RetentionBuildIoProgress | null;
  readonly remainingCandidates: bigint | null;
  readonly remainingLogicalIoBytes: bigint | null;
}
