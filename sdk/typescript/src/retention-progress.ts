import { ProtocolError } from "./errors.js";
import { parseExactJson } from "./exact-json.js";
import { closed, nullable, uint } from "./retention.js";
import type { RetentionBuildIoProgress, RetentionBuildProgress } from "./retention-write-models.js";

const IO_FIELDS = ["admitted_data_bytes", "data_operations", "completed_data_bytes", "completed_read_bytes",
  "completed_write_bytes", "completed_unclassified_bytes", "metadata_operations", "bootstrap_metadata_operations",
  "failed_operations", "cancelled_operations"];

/** Function-only module: no Error class or cyclic binding accessed on import. */
export function parseBuildProgress(raw: string): RetentionBuildProgress {
  if (typeof raw !== "string" || raw.length === 0 || raw.length > 2048) throw new ProtocolError("retention progress byte limit");
  const bytes = new TextEncoder().encode(raw);
  if (bytes.byteLength > 2048) throw new ProtocolError("retention progress byte limit");
  const item = closed(parseExactJson(bytes), ["version", "recovered_publication_bytes", "io",
    "remaining_candidates", "remaining_logical_io_bytes"]);
  if (uint(item.version) !== 1n) throw new ProtocolError("unknown retention progress version");
  let io: RetentionBuildIoProgress | null = null;
  if (item.io !== null) {
    const values = closed(item.io, IO_FIELDS);
    io = Object.freeze({admittedDataBytes:uint(values.admitted_data_bytes), dataOperations:uint(values.data_operations),
      completedDataBytes:uint(values.completed_data_bytes), completedReadBytes:uint(values.completed_read_bytes),
      completedWriteBytes:uint(values.completed_write_bytes), completedUnclassifiedBytes:uint(values.completed_unclassified_bytes),
      metadataOperations:uint(values.metadata_operations), bootstrapMetadataOperations:uint(values.bootstrap_metadata_operations),
      failedOperations:uint(values.failed_operations), cancelledOperations:uint(values.cancelled_operations)});
  }
  return Object.freeze({version:1, recoveredPublicationBytes:uint(item.recovered_publication_bytes), io,
    remainingCandidates:nullable(item.remaining_candidates), remainingLogicalIoBytes:nullable(item.remaining_logical_io_bytes)});
}
