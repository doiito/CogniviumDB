import { approvedRequestOptions, decodeResponse, prepareRequest, prepareEncodedRequest, type RequestOptions } from "./core.js";
import { registerCommand, buildCommand, failCommand, parseReceipt, validateWriteKey } from "./retention-write.js";
import type { RetentionRegisterRequest, RetentionBuildRequest, RetentionFailRequest, RetentionSwitchRequest, RetentionWriteResponse } from "./retention-write-models.js";
import { switchCommand } from "./retention-switch.js";
import { prepareCommand, observeCommand, refreshCommand, cancelCommand, catchSwitchCommand,
  catchOptions, type CatchUpCommand } from "./retention-catch-up.js";
import type { RetentionCatchUpCancelled, RetentionCatchUpRequest, RetentionCatchUpResponse,
  RetentionCatchUpSessionRequest, RetentionCatchUpSessionResponse, RetentionCatchUpSessionSwitchRequest } from "./retention-catch-up-models.js";
import { parseScrub, scrubCommand, scrubOptions } from "./retention-scrub.js";
import type { RetentionScrubRequest, RetentionScrubResponse } from "./retention-scrub-models.js";
import { planCommand, parsePlan } from "./retention-reclamation-plan.js";
import { terminalCommand, terminalOptions, type TerminalCommand } from "./retention-reclamation.js";
import { parseTerminal } from "./retention-reclamation-terminal.js";
import { inspectionOptions } from "./retention-contract.js";
import type { RetentionReclamationPlanRequest, RetentionReclamationPlanResponse, RetentionReclaimRequest,
  RetentionDiscardFailedRequest, RetentionTerminalHttpResponse } from "./retention-reclamation-models.js";
import type { ClientConfig } from "./config.js";
import {
  ACK_OUTBOX,
  CONSOLIDATE_MEMORY,
  GRAPH_RAG,
  INGEST,
  QUERY,
  QUERY_PAGE,
  QUERY_SQL,
  REAP_EXPIRED_MEMORIES,
  RECORD_MEMORY_FEEDBACK,
  RECORD_REVIEWED_MEMORY_FEEDBACK,
  REGISTER_CONTEXT,
  SEARCH_MEMORIES,
  SEARCH_MEMORY_FEEDBACK,
  UPSERT_MEMORY,
  UPSERT_SEMANTIC_DOCUMENT,
  deleteMemory,
  adjudicateMemoryFeedback,
  establishDeletionHold,
  getDeletionRecord,
  getMemoryConsolidation,
  getMemoryFeedback,
  getMemoryFeedbackAdjudication,
  listMemories,
  outbox,
  releaseDeletionHold,
  searchMemoryFeedbackAdjudications,
  semanticExport,
  type Endpoint,
  type OutboxQuery,
  type SemanticExportQuery,
} from "./endpoints.js";
import { ConfigurationError, InvalidRequestError, ProtocolError, RequestTimeoutError, ResponseTooLargeError } from "./errors.js";
import { parseExactJson, parseGeneralJson } from "./exact-json.js";
import { parseQueryAuditPage, queryAuditEndpoint, validateExpectedTenant } from "./query-audit.js";
import type { QueryAuditReadPage, QueryAuditReadRequest } from "./query-audit-models.js";
import { parseSchemaCatalogPage, schemaPageDecodeOptions, schemaPageEndpoint, snapshotSchemaPageRequest,
  type SchemaCatalogKind, type SchemaCatalogPage, type SchemaPageRequest } from "./schema-page.js";
import { parseProjectionRowsPage, parseSemanticDerivedPage, projectionRowsPageEndpoint,
  semanticDerivedPageEndpoint, semanticPageDecodeOptions, snapshotProjectionRowsPageRequest,
  snapshotSemanticDerivedPageRequest, type ProjectionRowsPage, type ProjectionRowsPageRequest,
  type SemanticDerivedPage, type SemanticDerivedPageRequest } from "./semantic-page.js";
import { generationId, generationsEndpoint, parseHealth, parseMetadata, parsePage, readEndpoint } from "./retention.js";
import type { RetentionGenerationMetadata, RetentionGenerationsRequest, RetentionGenerationsResponse, RetentionHealthResponse, RetentionReadRequest } from "./retention-models.js";
import type {
  ApiResponse,
  EvidenceBundle,
  GraphRagOptions,
  JsonObject,
  JsonValue,
  QueryIteratorOptions,
  SemanticExport,
} from "./models.js";
import { parseManagedWriteResponse, parseMemoryList, parseMemorySearchResponse, parseMemoryTtlReapResponse, parseMemoryFeedbackSearchResponse, parseMemoryFeedbackRecord, parseMemoryFeedbackAdjudicationSearchResponse, parseMemoryFeedbackAdjudicationState, parseMemoryConsolidationRecord } from "./memory.js";
import type { ManagedWriteResponse, MemoryRecord, MemorySearchResponse, MemoryTtlReapResponse, MemoryFeedbackSearchResponse, MemoryFeedbackRecord, MemoryFeedbackAdjudicationSearchResponse, MemoryFeedbackAdjudicationState, MemoryConsolidationRecord } from "./memory-models.js";
import { parseQueryPage, validateIteratorLimits } from "./pagination.js";
import { parseEvidenceBundle } from "./retrieval.js";
import { FetchTransport, type Transport } from "./transport.js";
import { NodeHttpsTransport } from "./node-transport.js";
import { hasTlsMaterial } from "./tls.js";
import { activeIndexEndpoint, activationCommand, buildIndexBody, buildIndexEndpoint, exactIndexEndpoint,
  parseIndexMetadata, parseIndexReclaim, parseIndexWrite, reclaimCommand, rollbackCommand,
  type IndexActivationRequest, type IndexBuildRequest, type IndexGenerationMetadata,
  type IndexReclaimRequest, type IndexReclaimResponse, type IndexRollbackRequest,
  type IndexWriteResponse } from "./encrypted-index.js";

export interface CallOptions {
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
}

export interface MutationOptions extends CallOptions {
  readonly idempotencyKey: string;
}

export interface GovernanceOptions extends CallOptions {
  readonly approvalBearerToken: string;
}

export interface OutboxOptions extends OutboxQuery, CallOptions {}
export interface ExportOptions extends SemanticExportQuery, CallOptions {}

export class Client {
  readonly #config: ClientConfig;
  readonly #transport: Transport;
  #closed = false;

  constructor(config: ClientConfig, options: { readonly transport?: Transport } = {}) {
    if (options.transport !== undefined && hasTlsMaterial(config)) {
      throw new ConfigurationError("built-in TLS material cannot be combined with a custom transport");
    }
    this.#config = config;
    this.#transport = options.transport
      ?? (config.baseUrl.startsWith("https://") ? new NodeHttpsTransport(config) : new FetchTransport());
  }

  close(): void {
    this.#transport.close?.();
    this.#closed = true;
  }

  toJSON(): Readonly<Record<string, unknown>> {
    return Object.freeze({ config: this.#config.toJSON(), closed: this.#closed });
  }

  async execute(
    endpoint: Endpoint,
    body?: JsonObject,
    options: RequestOptions = {},
  ): Promise<ApiResponse | SemanticExport> {
    this.#ensureOpen();
    const request = prepareRequest(this.#config, endpoint, body, options);
    const response = await this.#transport.execute(request);
    if (response.body.byteLength > request.maxResponseBytes) throw new ResponseTooLargeError(request.maxResponseBytes);
    return decodeResponse(endpoint, response);
  }

  async retentionGenerations(request: RetentionGenerationsRequest = {}, options: CallOptions = {}): Promise<RetentionGenerationsResponse> {
    return parsePage(await this.#retention(generationsEndpoint(request), options), request);
  }

  async retentionGeneration(generation: bigint | string | number, request: RetentionReadRequest = {}, options: CallOptions = {}): Promise<RetentionGenerationMetadata> {
    const id = generationId(generation);
    return parseMetadata(await this.#retention(readEndpoint(request, id), options), id);
  }

  async retentionHealth(request: RetentionReadRequest = {}, options: CallOptions = {}): Promise<RetentionHealthResponse> {
    return parseHealth(await this.#retention(readEndpoint(request), options));
  }

  async #retention(endpoint: Endpoint, options: CallOptions): Promise<unknown> {
    this.#ensureOpen();
    const request = prepareRequest(this.#config, endpoint, undefined, call(options));
    const response = await this.#transport.execute(request);
    if (response.body.byteLength > request.maxResponseBytes) throw new ResponseTooLargeError(request.maxResponseBytes);
    const result = decodeResponse(endpoint, response, parseExactJson);
    if (!("value" in result)) throw new ProtocolError("retention endpoint returned bytes");
    return result.value;
  }

  async queryAuditHistory(request: QueryAuditReadRequest, expectedTenant: string,
    options: CallOptions = {}): Promise<QueryAuditReadPage> {
    this.#ensureOpen();
    validateExpectedTenant(expectedTenant);
    const endpoint = queryAuditEndpoint(request);
    const wire = prepareRequest(this.#config, endpoint, undefined, call(options));
    const response = await this.#transport.execute(wire);
    if (response.body.byteLength > wire.maxResponseBytes) throw new ResponseTooLargeError(wire.maxResponseBytes);
    const result = decodeResponse(endpoint, response, (body) => parseExactJson(body, {
      maxBytes: wire.maxResponseBytes, maxNodes: 131072, signedNumbers: true,
    }));
    if (!("value" in result)) throw new ProtocolError("Query audit endpoint returned bytes");
    return parseQueryAuditPage(result.value, request, expectedTenant);
  }

  async schemaPage(kind: SchemaCatalogKind, request: SchemaPageRequest = {},
    options: CallOptions = {}): Promise<SchemaCatalogPage> {
    this.#ensureOpen();
    const snapshot = snapshotSchemaPageRequest(request);
    const endpoint = schemaPageEndpoint(kind, snapshot);
    const wire = prepareRequest(this.#config, endpoint, undefined, call(options));
    const response = await this.#transport.execute(wire);
    if (response.body.byteLength > wire.maxResponseBytes) throw new ResponseTooLargeError(wire.maxResponseBytes);
    const result = decodeResponse(endpoint, response, (body) =>
      parseGeneralJson(body, schemaPageDecodeOptions(snapshot)));
    if (!("value" in result)) throw new ProtocolError("schema page endpoint returned bytes");
    return parseSchemaCatalogPage(result.value, kind, snapshot);
  }

  contextPage(request: SchemaPageRequest = {}, options: CallOptions = {}): Promise<SchemaCatalogPage> {
    return this.schemaPage("context", request, options);
  }

  shapeSetPage(request: SchemaPageRequest = {}, options: CallOptions = {}): Promise<SchemaCatalogPage> {
    return this.schemaPage("shape_set", request, options);
  }

  ontologyPage(request: SchemaPageRequest = {}, options: CallOptions = {}): Promise<SchemaCatalogPage> {
    return this.schemaPage("ontology", request, options);
  }

  projectionSetPage(request: SchemaPageRequest = {}, options: CallOptions = {}): Promise<SchemaCatalogPage> {
    return this.schemaPage("projection_set", request, options);
  }

  async semanticDerivedPage(documentId: string, request: SemanticDerivedPageRequest = {},
    options: CallOptions = {}): Promise<SemanticDerivedPage> {
    this.#ensureOpen();
    const snapshot = snapshotSemanticDerivedPageRequest(request);
    const endpoint = semanticDerivedPageEndpoint(documentId, snapshot);
    const wire = prepareRequest(this.#config, endpoint, undefined, call(options));
    const response = await this.#transport.execute(wire);
    if (response.body.byteLength > wire.maxResponseBytes) throw new ResponseTooLargeError(wire.maxResponseBytes);
    const result = decodeResponse(endpoint, response, (body) =>
      parseGeneralJson(body, semanticPageDecodeOptions(snapshot)));
    if (!("value" in result)) throw new ProtocolError("semantic derived page endpoint returned bytes");
    return parseSemanticDerivedPage(result.value, documentId, snapshot);
  }

  async projectionRowsPage(projectionSetId: string, request: ProjectionRowsPageRequest = {},
    options: CallOptions = {}): Promise<ProjectionRowsPage> {
    this.#ensureOpen();
    const snapshot = snapshotProjectionRowsPageRequest(request);
    const endpoint = projectionRowsPageEndpoint(projectionSetId, snapshot);
    const wire = prepareRequest(this.#config, endpoint, undefined, call(options));
    const response = await this.#transport.execute(wire);
    if (response.body.byteLength > wire.maxResponseBytes) throw new ResponseTooLargeError(wire.maxResponseBytes);
    const result = decodeResponse(endpoint, response, (body) =>
      parseGeneralJson(body, semanticPageDecodeOptions(snapshot)));
    if (!("value" in result)) throw new ProtocolError("projection rows page endpoint returned bytes");
    return parseProjectionRowsPage(result.value, projectionSetId, snapshot);
  }

  async catchUpRetentionGeneration(request: RetentionCatchUpRequest, options: CallOptions = {}): Promise<RetentionCatchUpSessionResponse> {
    this.#ensureOpen();
    return this.#catchUp(prepareCommand(request),catchOptions(options,false));
  }

  async retentionCatchUpStatus(request: RetentionCatchUpSessionRequest, options: CallOptions = {}): Promise<RetentionCatchUpSessionResponse> {
    this.#ensureOpen();
    return this.#catchUp(observeCommand("status",request),catchOptions(options,false));
  }

  async advanceRetentionCatchUpSession(request: RetentionCatchUpSessionRequest, options: CallOptions = {}): Promise<RetentionCatchUpSessionResponse> {
    this.#ensureOpen();
    return this.#catchUp(observeCommand("advance",request),catchOptions(options,false));
  }

  async activateRetentionCatchUpSession(request: RetentionCatchUpSessionSwitchRequest, options: MutationOptions): Promise<RetentionWriteResponse> {
    this.#ensureOpen();
    return this.#catchUp(catchSwitchCommand(request,false),catchOptions(options,true));
  }

  async rollbackRetentionCatchUpSession(request: RetentionCatchUpSessionSwitchRequest, options: MutationOptions): Promise<RetentionWriteResponse> {
    this.#ensureOpen();
    return this.#catchUp(catchSwitchCommand(request,true),catchOptions(options,true));
  }

  async refreshRetentionCatchUpSession(request: RetentionCatchUpSessionRequest, options: CallOptions = {}): Promise<RetentionCatchUpResponse> {
    this.#ensureOpen();
    return this.#catchUp(refreshCommand(request),catchOptions(options,false));
  }

  async cancelRetentionCatchUpSession(request: RetentionCatchUpSessionRequest, options: CallOptions = {}): Promise<RetentionCatchUpCancelled> {
    this.#ensureOpen();
    return this.#catchUp(cancelCommand(request),catchOptions(options,false));
  }

  async #catchUp<T>(command: CatchUpCommand<T>, options: RequestOptions): Promise<T> {
    const prepared = prepareEncodedRequest(this.#config,command.endpoint,command.body,options);
    const response = await this.#transport.execute(prepared);
    if (response.body.byteLength > prepared.maxResponseBytes) throw new ResponseTooLargeError(prepared.maxResponseBytes);
    const result = decodeResponse(command.endpoint,response,command.decode);
    if (!("value" in result)) throw new ProtocolError("retention catch-up returned bytes");
    return result.value;
  }

  async scrubRetentionGeneration(generation: bigint | string | number, request: RetentionScrubRequest = {}, options: CallOptions = {}): Promise<RetentionScrubResponse> {
    this.#ensureOpen();
    const command = scrubCommand(generation, request);
    const prepared = prepareEncodedRequest(this.#config, command.endpoint, command.body, scrubOptions(options));
    const response = await this.#transport.execute(prepared);
    if (response.body.byteLength > prepared.maxResponseBytes) throw new ResponseTooLargeError(prepared.maxResponseBytes);
    const result = decodeResponse(command.endpoint, response, (body) => parseScrub(body, command));
    if (!("value" in result)) throw new ProtocolError("retention scrub returned bytes");
    return result.value;
  }

  async planRetentionReclamation(request: RetentionReclamationPlanRequest, options: CallOptions = {}): Promise<RetentionReclamationPlanResponse> {
    this.#ensureOpen();
    const command = planCommand(request);
    const prepared = prepareEncodedRequest(this.#config,command.endpoint,command.body,inspectionOptions(options));
    const response = await this.#transport.execute(prepared);
    if (response.body.byteLength > prepared.maxResponseBytes) throw new ResponseTooLargeError(prepared.maxResponseBytes);
    const result = decodeResponse(command.endpoint,response,(body) => parsePlan(body,command));
    if (!("value" in result)) throw new ProtocolError("retention plan returned bytes");
    return result.value;
  }

  async reclaimRetentionGenerations(request: RetentionReclaimRequest, options: MutationOptions): Promise<RetentionTerminalHttpResponse> {
    this.#ensureOpen();
    return this.#reclamationTerminal(terminalCommand(request,true),options);
  }

  async discardFailedRetentionGenerations(request: RetentionDiscardFailedRequest, options: MutationOptions): Promise<RetentionTerminalHttpResponse> {
    this.#ensureOpen();
    return this.#reclamationTerminal(terminalCommand(request,false),options);
  }

  async #reclamationTerminal(command: TerminalCommand, options: MutationOptions): Promise<RetentionTerminalHttpResponse> {
    const prepared = prepareEncodedRequest(this.#config,command.endpoint,command.body,terminalOptions(options));
    const response = await this.#transport.execute(prepared);
    if (response.body.byteLength > prepared.maxResponseBytes) throw new ResponseTooLargeError(prepared.maxResponseBytes);
    const result = decodeResponse(command.endpoint,response,(body) => parseTerminal(body,command));
    if (!("value" in result)) throw new ProtocolError("retention terminal returned bytes");
    return result.value;
  }

  async registerRetentionGeneration(request: RetentionRegisterRequest, options: MutationOptions): Promise<RetentionWriteResponse> {
    return this.#retentionWrite(registerCommand(request), "building", options);
  }

  async buildRetentionGeneration(generation: bigint | string | number, request: RetentionBuildRequest, options: MutationOptions): Promise<RetentionWriteResponse> {
    return this.#retentionWrite(buildCommand(generation, request), "ready", options, generationId(generation));
  }

  async failRetentionGeneration(generation: bigint | string | number, request: RetentionFailRequest, options: MutationOptions): Promise<RetentionWriteResponse> {
    return this.#retentionWrite(failCommand(generation, request), "failed", options, generationId(generation));
  }

  async activateRetentionGeneration(generation: bigint | string | number, request: RetentionSwitchRequest, options: MutationOptions): Promise<RetentionWriteResponse> {
    return this.#retentionWrite(switchCommand(generation, request, false), "active", options, generationId(generation));
  }

  async rollbackRetentionGeneration(generation: bigint | string | number, request: RetentionSwitchRequest, options: MutationOptions): Promise<RetentionWriteResponse> {
    return this.#retentionWrite(switchCommand(generation, request, true), "active", options, generationId(generation));
  }

  async #retentionWrite(command: readonly [Endpoint, Uint8Array], state: RetentionWriteResponse["state"], options: MutationOptions, generation?: bigint): Promise<RetentionWriteResponse> {
    this.#ensureOpen();
    validateWriteKey(options?.idempotencyKey);
    const request = prepareEncodedRequest(this.#config, command[0], command[1], mutation(options));
    const response = await this.#transport.execute(request);
    if (response.body.byteLength > request.maxResponseBytes) throw new ResponseTooLargeError(request.maxResponseBytes);
    const result = decodeResponse(command[0], response, (body) => parseReceipt(body, state, generation));
    if (!("value" in result)) throw new ProtocolError("retention write returned bytes");
    return result.value;
  }

  ingest(request: JsonObject, options: MutationOptions): Promise<JsonValue> {
    return this.#json(INGEST, request, mutation(options));
  }

  buildIndexGeneration(request: IndexBuildRequest, options: MutationOptions): Promise<IndexWriteResponse> {
    return this.#indexRequest(buildIndexEndpoint(), buildIndexBody(request), mutation(options), parseIndexWrite);
  }

  activeIndexGeneration(indexId: string, options: CallOptions = {}): Promise<IndexGenerationMetadata> {
    return this.#indexRequest(activeIndexEndpoint(indexId), undefined, call(options), parseIndexMetadata);
  }

  indexGeneration(indexId: string, generation: bigint | string | number,
    options: CallOptions = {}): Promise<IndexGenerationMetadata> {
    return this.#indexRequest(exactIndexEndpoint(indexId, generation), undefined, call(options), parseIndexMetadata);
  }

  activateIndexGeneration(indexId: string, request: IndexActivationRequest,
    options: MutationOptions): Promise<IndexWriteResponse> {
    const [endpoint, body] = activationCommand(indexId, request);
    return this.#indexRequest(endpoint, body, mutation(options), parseIndexWrite);
  }

  rollbackIndexGeneration(indexId: string, request: IndexRollbackRequest,
    options: MutationOptions): Promise<IndexWriteResponse> {
    const [endpoint, body] = rollbackCommand(indexId, request);
    return this.#indexRequest(endpoint, body, mutation(options), parseIndexWrite);
  }

  reclaimIndexGenerations(indexId: string, request: IndexReclaimRequest,
    options: MutationOptions): Promise<IndexReclaimResponse> {
    const [endpoint, body] = reclaimCommand(indexId, request);
    return this.#indexRequest(endpoint, body, mutation(options), parseIndexReclaim);
  }

  query(request: JsonObject, options: CallOptions = {}): Promise<JsonValue> {
    return this.#json(QUERY, request, call(options));
  }

  querySql(request: JsonObject, options: CallOptions = {}): Promise<JsonValue> {
    return this.#json(QUERY_SQL, request, call(options));
  }

  queryPage(request: JsonObject, options: CallOptions = {}): Promise<JsonValue> {
    return this.#json(QUERY_PAGE, request, call(options));
  }

  async *iterateQueryRows(
    query: JsonObject,
    options: QueryIteratorOptions = {},
  ): AsyncGenerator<JsonValue, void, void> {
    const pageRows = options.pageRows ?? 1000;
    const maxPages = options.maxPages ?? 100;
    const maxRows = options.maxRows ?? 100_000;
    const totalTimeoutMs = options.totalTimeoutMs ?? this.#config.requestTimeoutMs;
    validateIteratorLimits(pageRows, maxPages, maxRows, totalTimeoutMs);
    if (totalTimeoutMs > this.#config.requestTimeoutMs) {
      throw new InvalidRequestError(
        "totalTimeoutMs cannot exceed the configured request timeout",
      );
    }
    const deadline = performance.now() + totalTimeoutMs;
    let request: JsonObject = {
      query,
      page_rows: pageRows,
      execution: options.execution ?? "materialized",
    };
    const seen = new Set<string>();
    let emitted = 0;
    for (let pageIndex = 0; pageIndex < maxPages; pageIndex += 1) {
      const remaining = deadline - performance.now();
      if (remaining <= 0) throw new RequestTimeoutError("query page iterator deadline expired");
      const page = parseQueryPage(
        await this.queryPage(request, {
          timeoutMs: Math.min(remaining, this.#config.requestTimeoutMs),
          ...(options.signal === undefined ? {} : { signal: options.signal }),
        }),
      );
      if (emitted + page.rows.length > maxRows) {
        throw new InvalidRequestError("query page iterator exceeded maxRows");
      }
      for (const row of page.rows) yield row;
      emitted += page.rows.length;
      if (page.complete) return;
      const continuation = page.continuation;
      if (continuation === null) throw new ProtocolError("query page continuation is missing");
      if (seen.has(continuation)) throw new ProtocolError("query page continuation repeated");
      seen.add(continuation);
      request = { continuation };
    }
    throw new InvalidRequestError("query page iterator exceeded maxPages");
  }

  graphRag(options: GraphRagOptions): Promise<EvidenceBundle> {
    const request: Record<string, JsonValue> = {
      query: options.query,
      query_vector: [...(options.queryVector ?? [])],
      max_hops: options.maxHops ?? 2,
      max_candidates: options.maxCandidates ?? 500,
      max_index_work: options.maxIndexWork ?? 1_000_000,
      max_evidence: options.maxEvidence ?? 30,
      mode: options.mode ?? "strict",
    };
    if (options.validTime !== undefined) request.valid_time = options.validTime;
    if (options.snapshotSeq !== undefined) request.snapshot_seq = options.snapshotSeq;
    return this.#json(GRAPH_RAG, request, call(options)).then(parseEvidenceBundle);
  }

  registerContext(request: JsonObject, options: MutationOptions): Promise<JsonValue> {
    return this.#json(REGISTER_CONTEXT, request, mutation(options));
  }

  upsertSemanticDocument(request: JsonObject, options: MutationOptions): Promise<JsonValue> {
    return this.#json(UPSERT_SEMANTIC_DOCUMENT, request, mutation(options));
  }

  upsertMemory(request: JsonObject, options: MutationOptions): Promise<ManagedWriteResponse> {
    return this.#json(UPSERT_MEMORY, request, mutation(options)).then(parseManagedWriteResponse);
  }

  listMemories(agentId?: string, options: CallOptions = {}): Promise<readonly MemoryRecord[]> {
    return this.#json(listMemories(agentId), undefined, call(options)).then(parseMemoryList);
  }

  searchMemories(request: JsonObject, options: CallOptions = {}): Promise<MemorySearchResponse> {
    return this.#json(SEARCH_MEMORIES, request, call(options)).then(parseMemorySearchResponse);
  }

  reapExpiredMemories(request: JsonObject, options: MutationOptions): Promise<MemoryTtlReapResponse> {
    return this.#json(REAP_EXPIRED_MEMORIES, request, mutation(options)).then(parseMemoryTtlReapResponse);
  }

  deleteMemory(memoryId: string, request: JsonObject, options: MutationOptions): Promise<ManagedWriteResponse> {
    return this.#json(deleteMemory(memoryId), request, mutation(options)).then(parseManagedWriteResponse);
  }

  recordMemoryFeedback(request: JsonObject, options: MutationOptions): Promise<ManagedWriteResponse> {
    return this.#json(RECORD_MEMORY_FEEDBACK, request, mutation(options)).then(parseManagedWriteResponse);
  }

  recordReviewedMemoryFeedback(request: JsonObject, options: MutationOptions): Promise<ManagedWriteResponse> {
    return this.#json(RECORD_REVIEWED_MEMORY_FEEDBACK, request, mutation(options)).then(parseManagedWriteResponse);
  }

  searchMemoryFeedback(request: JsonObject, options: CallOptions = {}): Promise<MemoryFeedbackSearchResponse> {
    return this.#json(SEARCH_MEMORY_FEEDBACK, request, call(options)).then(parseMemoryFeedbackSearchResponse);
  }

  getMemoryFeedback(feedbackId: string, options: CallOptions = {}): Promise<MemoryFeedbackRecord> {
    return this.#json(getMemoryFeedback(feedbackId), undefined, call(options)).then(parseMemoryFeedbackRecord);
  }

  adjudicateMemoryFeedback(feedbackId: string, request: JsonObject, options: MutationOptions): Promise<ManagedWriteResponse> {
    return this.#json(adjudicateMemoryFeedback(feedbackId), request, mutation(options)).then(parseManagedWriteResponse);
  }

  getMemoryFeedbackAdjudication(feedbackId: string, options: CallOptions = {}): Promise<MemoryFeedbackAdjudicationState> {
    return this.#json(getMemoryFeedbackAdjudication(feedbackId), undefined, call(options)).then(parseMemoryFeedbackAdjudicationState);
  }

  searchMemoryFeedbackAdjudications(feedbackId: string, request: JsonObject, options: CallOptions = {}): Promise<MemoryFeedbackAdjudicationSearchResponse> {
    return this.#json(searchMemoryFeedbackAdjudications(feedbackId), request, call(options)).then(parseMemoryFeedbackAdjudicationSearchResponse);
  }

  consolidateMemory(request: JsonObject, options: MutationOptions): Promise<ManagedWriteResponse> {
    return this.#json(CONSOLIDATE_MEMORY, request, mutation(options)).then(parseManagedWriteResponse);
  }

  getMemoryConsolidation(consolidationId: string, options: CallOptions = {}): Promise<MemoryConsolidationRecord> {
    return this.#json(getMemoryConsolidation(consolidationId), undefined, call(options)).then(parseMemoryConsolidationRecord);
  }

  outbox(options: OutboxOptions = {}): Promise<JsonValue> {
    return this.#json(
      outbox({
        ...(options.consumer === undefined ? {} : { consumer: options.consumer }),
        ...(options.afterSeq === undefined ? {} : { afterSeq: options.afterSeq }),
        ...(options.limit === undefined ? {} : { limit: options.limit }),
      }),
      undefined,
      call(options),
    );
  }

  ackOutbox(request: JsonObject, options: MutationOptions): Promise<JsonValue> {
    return this.#json(ACK_OUTBOX, request, mutation(options));
  }

  establishDeletionHold(
    deletionId: string,
    request: JsonObject,
    options: GovernanceOptions,
  ): Promise<JsonValue> {
    return this.#json(
      establishDeletionHold(deletionId),
      request,
      approvedRequestOptions(options.approvalBearerToken, call(options)),
    );
  }

  getDeletionRecord(deletionId: string, options: CallOptions = {}): Promise<JsonValue> {
    return this.#json(getDeletionRecord(deletionId), undefined, call(options));
  }

  releaseDeletionHold(
    deletionId: string,
    request: JsonObject,
    options: GovernanceOptions,
  ): Promise<JsonValue> {
    return this.#json(
      releaseDeletionHold(deletionId),
      request,
      approvedRequestOptions(options.approvalBearerToken, call(options)),
    );
  }

  async semanticExport(documentId: string, options: ExportOptions = {}): Promise<SemanticExport> {
    const endpoint = semanticExport(documentId, {
      ...(options.format === undefined ? {} : { format: options.format }),
      ...(options.snapshotSeq === undefined ? {} : { snapshotSeq: options.snapshotSeq }),
      ...(options.maximumBytes === undefined ? {} : { maximumBytes: options.maximumBytes }),
      ...(options.deadlineMs === undefined ? {} : { deadlineMs: options.deadlineMs }),
    });
    const result = await this.execute(endpoint, undefined, call(options));
    if (!("content" in result)) {
      throw new ProtocolError("semantic export endpoint returned JSON unexpectedly");
    }
    return result;
  }

  async #json(
    endpoint: Endpoint,
    body: JsonObject | undefined,
    options: RequestOptions,
  ): Promise<JsonValue> {
    const result = await this.execute(endpoint, body, options);
    if (!("value" in result)) throw new ProtocolError("JSON endpoint returned bytes unexpectedly");
    return result.value;
  }

  async #indexRequest<Value>(endpoint: Endpoint, body: JsonObject | Uint8Array | undefined,
    options: RequestOptions, parse: (bytes: Uint8Array) => Value): Promise<Value> {
    this.#ensureOpen();
    const request = body instanceof Uint8Array
      ? prepareEncodedRequest(this.#config, endpoint, body, options)
      : prepareRequest(this.#config, endpoint, body, options);
    const response = await this.#transport.execute(request);
    if (response.body.byteLength > request.maxResponseBytes) throw new ResponseTooLargeError(request.maxResponseBytes);
    const result = decodeResponse(endpoint, response, parse);
    if (!("value" in result)) throw new ProtocolError("encrypted index endpoint returned bytes");
    return result.value;
  }

  #ensureOpen(): void {
    if (this.#closed) throw new InvalidRequestError("client is closed");
  }
}

function call(options: CallOptions): RequestOptions {
  return {
    ...(options.timeoutMs === undefined ? {} : { timeoutMs: options.timeoutMs }),
    ...(options.signal === undefined ? {} : { signal: options.signal }),
  };
}

function mutation(options: MutationOptions): RequestOptions {
  return { ...call(options), idempotencyKey: options.idempotencyKey };
}
