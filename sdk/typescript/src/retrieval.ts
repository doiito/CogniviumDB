import {
  objectValue,
  uintField,
  integerField,
  frozenArray,
  stringArray,
  booleanField,
  required,
  finiteField,
  stringField,
  enumField,
  nullableIntegerField,
  nullableUintField,
  numberArray,
  nullableStringField,
  stringValue,
  integerValue,
  finiteValue,
  invalid,
} from "./wire.js";
import type {
  ArtifactEvidenceRef,
  Claim,
  ClaimStatus,
  ContradictionEvidenceLink,
  ContradictionPolarity,
  ContradictionRelation,
  ContradictionResolution,
  ContradictionResolutionKind,
  ContradictionResolver,
  ContradictionResolverKind,
  ContradictionStatus,
  Evidence,
  EvidenceBundle,
  JsonValue,
  RankedFact,
  RetrievalTrace,
  TypedValue,
} from "./models.js";

const CLAIM_STATUSES = [
  "proposed",
  "verified",
  "contested",
  "rejected",
  "superseded",
  "expired",
] as const satisfies readonly ClaimStatus[];
const CONTRADICTION_STATUSES = ["open", "resolved"] as const satisfies readonly ContradictionStatus[];
const POLARITIES = ["support", "refute"] as const satisfies readonly ContradictionPolarity[];
const RESOLUTION_KINDS = [
  "dominant_claim",
  "context_dependent",
  "false_positive",
] as const satisfies readonly ContradictionResolutionKind[];
const RESOLVER_KINDS = ["reviewer", "policy"] as const satisfies readonly ContradictionResolverKind[];

export function parseEvidenceBundle(value: JsonValue): EvidenceBundle {
  const root = objectValue(value, "retrieval response");
  return Object.freeze({
    snapshotSeq: uintField(root, "snapshot_seq", "retrieval response"),
    validTime: integerField(root, "valid_time", "retrieval response"),
    facts: frozenArray(root, "facts", "retrieval response", parseFact),
    evidence: frozenArray(root, "evidence", "retrieval response", parseEvidence),
    conflicts: stringArray(root, "conflicts", "retrieval response"),
    conflictRelations: frozenArray(
      root,
      "conflict_relations",
      "retrieval response",
      parseRelation,
    ),
    missingEvidence: stringArray(root, "missing_evidence", "retrieval response"),
    truncated: booleanField(root, "truncated", "retrieval response"),
    degradation: stringArray(root, "degradation", "retrieval response"),
    trace: parseTrace(required(root, "trace", "retrieval response"), "trace"),
    raw: Object.freeze({ ...root }),
  });
}

function parseFact(value: JsonValue, path: string): RankedFact {
  const item = objectValue(value, path);
  return Object.freeze({
    claim: parseClaim(required(item, "claim", path), `${path}.claim`),
    score: finiteField(item, "score", path),
    channels: stringArray(item, "channels", path),
  });
}

function parseClaim(value: JsonValue, path: string): Claim {
  const item = objectValue(value, path);
  const attributes = objectValue(required(item, "attributes", path), `${path}.attributes`);
  return Object.freeze({
    id: stringField(item, "id", path),
    tenantId: stringField(item, "tenant_id", path),
    subject: stringField(item, "subject", path),
    predicate: stringField(item, "predicate", path),
    object: parseTypedValue(required(item, "object", path), `${path}.object`),
    status: enumField(item, "status", path, CLAIM_STATUSES),
    validFrom: integerField(item, "valid_from", path),
    validTo: nullableIntegerField(item, "valid_to", path),
    systemFrom: uintField(item, "system_from", path),
    systemTo: nullableUintField(item, "system_to", path),
    evidenceIds: stringArray(item, "evidence_ids", path),
    confidence: finiteField(item, "confidence", path),
    text: stringField(item, "text", path, true),
    embedding: numberArray(item, "embedding", path),
    observationId: stringField(item, "observation_id", path),
    attributes: Object.freeze({ ...attributes }),
    supersededBy: nullableStringField(item, "superseded_by", path),
  });
}

function parseTypedValue(value: JsonValue, path: string): TypedValue {
  const item = objectValue(value, path);
  const kind = stringField(item, "type", path);
  const payload = required(item, "value", path);
  switch (kind) {
    case "string":
    case "resource":
      return Object.freeze({ type: kind, value: stringValue(payload, `${path}.value`, true) });
    case "integer":
      return Object.freeze({ type: kind, value: integerValue(payload, `${path}.value`) });
    case "float":
      return Object.freeze({ type: kind, value: finiteValue(payload, `${path}.value`) });
    case "boolean":
      if (typeof payload !== "boolean") invalid(`${path}.value must be a boolean`);
      return Object.freeze({ type: kind, value: payload });
    case "json":
      return Object.freeze({ type: kind, value: payload });
    default:
      return invalid(`${path}.type has an unsupported value`);
  }
}

function parseEvidence(value: JsonValue, path: string): Evidence {
  const item = objectValue(value, path);
  const artifact = required(item, "artifact_ref", path);
  return Object.freeze({
    id: stringField(item, "id", path),
    tenantId: stringField(item, "tenant_id", path),
    artifactUri: stringField(item, "artifact_uri", path),
    contentHash: stringField(item, "content_hash", path),
    locator: stringField(item, "locator", path, true),
    trust: finiteField(item, "trust", path),
    commitSeq: uintField(item, "commit_seq", path),
    artifactRef: artifact === null ? null : parseArtifactRef(artifact, `${path}.artifact_ref`),
  });
}

function parseArtifactRef(value: JsonValue, path: string): ArtifactEvidenceRef {
  const item = objectValue(value, path);
  return Object.freeze({
    artifactId: stringField(item, "artifact_id", path),
    artifactVersion: uintField(item, "artifact_version", path),
    artifactSystemFrom: uintField(item, "artifact_system_from", path),
  });
}

function parseRelation(value: JsonValue, path: string): ContradictionRelation {
  const item = objectValue(value, path);
  const resolution = required(item, "resolution", path);
  return Object.freeze({
    id: stringField(item, "id", path),
    tenantId: stringField(item, "tenant_id", path),
    leftClaimId: stringField(item, "left_claim_id", path),
    rightClaimId: stringField(item, "right_claim_id", path),
    status: enumField(item, "status", path, CONTRADICTION_STATUSES),
    evidenceLinks: frozenArray(item, "evidence_links", path, parseLink),
    reasonCode: stringField(item, "reason_code", path),
    reason: stringField(item, "reason", path),
    createdCommitSeq: uintField(item, "created_commit_seq", path),
    openedCommitSeq: uintField(item, "opened_commit_seq", path),
    systemFrom: uintField(item, "system_from", path),
    systemTo: nullableUintField(item, "system_to", path),
    resolution: resolution === null ? null : parseResolution(resolution, `${path}.resolution`),
    resolvedCommitSeq: nullableUintField(item, "resolved_commit_seq", path),
  });
}

function parseLink(value: JsonValue, path: string): ContradictionEvidenceLink {
  const item = objectValue(value, path);
  return Object.freeze({
    claimId: stringField(item, "claim_id", path),
    evidenceId: stringField(item, "evidence_id", path),
    polarity: enumField(item, "polarity", path, POLARITIES),
  });
}

function parseResolution(value: JsonValue, path: string): ContradictionResolution {
  const item = objectValue(value, path);
  return Object.freeze({
    kind: enumField(item, "kind", path, RESOLUTION_KINDS),
    dominantClaimId: nullableStringField(item, "dominant_claim_id", path),
    resolver: parseResolver(required(item, "resolver", path), `${path}.resolver`),
    reasonCode: stringField(item, "reason_code", path),
    reason: stringField(item, "reason", path),
  });
}

function parseResolver(value: JsonValue, path: string): ContradictionResolver {
  const item = objectValue(value, path);
  return Object.freeze({
    kind: enumField(item, "kind", path, RESOLVER_KINDS),
    id: stringField(item, "id", path),
    version: nullableStringField(item, "version", path),
  });
}

function parseTrace(value: JsonValue, path: string): RetrievalTrace {
  const item = objectValue(value, path);
  return Object.freeze({
    traceId: stringField(item, "trace_id", path),
    snapshotSeq: uintField(item, "snapshot_seq", path),
    textCandidates: uintField(item, "text_candidates", path),
    vectorCandidates: uintField(item, "vector_candidates", path),
    sparseCandidates: uintField(item, "sparse_candidates", path),
    expandedCandidates: uintField(item, "expanded_candidates", path),
    filteredCandidates: uintField(item, "filtered_candidates", path),
    elapsedMicros: uintField(item, "elapsed_micros", path),
    textIndexGeneration: uintField(item, "text_index_generation", path),
    vectorIndexGeneration: uintField(item, "vector_index_generation", path),
    sparseIndexGeneration: nullableUintField(item, "sparse_index_generation", path),
    sparseIndexWatermark: nullableUintField(item, "sparse_index_watermark", path),
    graphIndexGeneration: uintField(item, "graph_index_generation", path),
    graphAccessOperator: nullableStringField(item, "graph_access_operator", path),
    graphAdjacencyVisits: nullableUintField(item, "graph_adjacency_visits", path),
    indexDegradationReason: nullableStringField(item, "index_degradation_reason", path),
  });
}
