/** One fresh base inspection, not current-overlay/whole-database certification. */
export interface RetentionInspectionLimits {
  readonly deadlineMs?: number;
  readonly maximumCandidates?: bigint;
  readonly maximumLogicalIoBytes?: bigint;
  readonly maximumDeviceIoBytes?: bigint;
  readonly maximumMetadataOperations?: bigint;
}
export interface RetentionScrubRequest {
  readonly limits?: RetentionInspectionLimits;
}
export interface RetentionScrubResponse {
  readonly generation: bigint;
  readonly state: "ready" | "active" | "retired";
  readonly baseSeq: bigint;
  readonly catalogRevision: bigint;
  readonly scope: "base_artifact";
  readonly fullArtifact: true;
  readonly checkedArtifacts: bigint;
  readonly checkedDependencies: bigint;
  readonly checkedPages: bigint;
  readonly checkedBytes: bigint;
  readonly examinedCandidates: bigint;
  readonly logicalIoBytes: bigint;
  readonly deviceReadBytes: bigint;
  readonly deviceWriteBytes: bigint;
  readonly deviceMetadataOperations: bigint;
}
