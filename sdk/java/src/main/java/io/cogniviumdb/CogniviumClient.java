package io.cogniviumdb;

import java.io.IOException;
import java.math.BigInteger;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public final class CogniviumClient implements AutoCloseable {
    public static final String PROTOCOL_VERSION = "1";
    public static final String PROTOCOL_VERSION_HEADER = "X-Cognivium-Protocol-Version";
    private static final int MAX_IDEMPOTENCY_KEY_BYTES = 512;

    private final ClientConfig config;
    private final HttpTransport transport;
    private final AtomicBoolean closed = new AtomicBoolean();

    public CogniviumClient(ClientConfig config) throws ClientException {
        if (config == null) {
            throw new ClientException(ClientException.Kind.CONFIGURATION, "config is required");
        }
        this.config = config;
        this.transport = defaultTransport(config);
    }

    /** Transfers exclusive ownership of the transport to this client. */
    public CogniviumClient(ClientConfig config, HttpTransport transport) throws ClientException {
        if (config == null || transport == null) {
            throw new ClientException(ClientException.Kind.CONFIGURATION, "config and transport are required");
        }
        if (config.tls().configured()) {
            throw new ClientException(ClientException.Kind.CONFIGURATION,
                    "built-in TLS material cannot be combined with a custom transport");
        }
        this.config = config;
        this.transport = transport;
    }

    private static HttpTransport defaultTransport(ClientConfig config) throws ClientException {
        if (config == null) {
            throw new ClientException(ClientException.Kind.CONFIGURATION, "config is required");
        }
        try {
            return new SocketHttpTransport(config);
        } catch (RuntimeException error) {
            throw new ClientException(ClientException.Kind.CONFIGURATION, "TLS initialization failed", error);
        }
    }

    public Response execute(Endpoint endpoint, byte[] jsonBody, RequestOptions options)
            throws ClientException, ApiException {
        if (endpoint == null || options == null) {
            throw invalid("endpoint and options are required");
        }
        if (closed.get()) {
            throw invalid("client is closed");
        }
        validateRequest(endpoint, jsonBody, options);
        if (jsonBody != null && jsonBody.length > config.maxRequestBytes()) {
            throw new ClientException(ClientException.Kind.REQUEST_TOO_LARGE,
                    "request exceeds " + config.maxRequestBytes() + " bytes");
        }
        long deadlineNanos = System.nanoTime() + millisToNanos(effectiveTimeout(options));
        try {
            Map<String, String> headers = new LinkedHashMap<String, String>();
            headers.put("Authorization", "Bearer " + config.bearerToken());
            headers.put("Accept", "application/json");
            headers.put("User-Agent", config.userAgent());
            headers.put(PROTOCOL_VERSION_HEADER, PROTOCOL_VERSION);
            String approval = options.approvalBearerToken();
            if (approval != null) {
                headers.put("X-Cognivium-Approval-Authorization", "Bearer " + approval);
            }
            if (jsonBody != null) {
                headers.put("Content-Type", "application/json");
                String key = options.idempotencyKey();
                if (key != null) {
                    headers.put("Idempotency-Key", key);
                }
            }
            int maximum = endpoint.maxResponseBytes() > 0
                    ? Math.min(config.maxResponseBytes(), endpoint.maxResponseBytes()) : config.maxResponseBytes();
            TransportDeadline.remainingMillis(deadlineNanos);
            TransportResponse received = transport.exchange(new TransportRequest(config.baseUri(), endpoint.method(),
                    endpoint.pathAndQuery(), headers, jsonBody, deadlineNanos, config.connectTimeoutMillis(), maximum));
            TransportDeadline.remainingMillis(deadlineNanos);
            if (received == null) { throw Http1Codec.protocol(); }
            int status = received.status();
            byte[] body = received.bodyBytes();
            String declared = received.header("Content-Length");
            if (body.length > maximum || (status != 204 && status != 304 && declared != null
                    && Http1Codec.number(declared, 10, Long.MAX_VALUE) > maximum)) {
                throw Http1Codec.tooLarge();
            }
            String version = received.header(PROTOCOL_VERSION_HEADER);
            if (!PROTOCOL_VERSION.equals(version)) {
                throw new ClientException(ClientException.Kind.PROTOCOL,
                        "missing or unsupported response protocol version " + version);
            }
            if (body.length != 0 && !"application/json".equals(mediaType(received.header("Content-Type")))) {
                throw new ClientException(ClientException.Kind.PROTOCOL,
                        "non-empty response is not application/json");
            }
            if (status < 200 || status >= 300) {
                throw apiError(status, body);
            }
            return new Response(status, version, received.header("X-Request-ID"), body);
        } catch (SocketTimeoutException error) {
            throw new ClientException(ClientException.Kind.TIMEOUT, "request deadline exceeded", error);
        } catch (ClientException | ApiException error) {
            throw error;
        } catch (IOException error) {
            throw new ClientException(ClientException.Kind.TRANSPORT, "HTTP transport failed", error);
        }
    }

    public Response execute(Endpoint endpoint, String jsonBody, RequestOptions options)
            throws ClientException, ApiException {
        return execute(endpoint,
                jsonBody == null ? null : jsonBody.getBytes(StandardCharsets.UTF_8), options);
    }

    public Response ingest(String idempotencyKey, String jsonBody) throws ClientException, ApiException {
        return execute(Endpoint.ingest(), jsonBody, RequestOptions.idempotent(idempotencyKey));
    }

    public Response buildIndexGeneration(String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(Endpoint.buildIndexGeneration(), jsonBody,
                RequestOptions.idempotent(idempotencyKey));
    }

    public Response activeIndexGeneration(String indexId) throws ClientException, ApiException {
        return execute(Endpoint.activeIndexGeneration(indexId), (byte[]) null,
                RequestOptions.defaults());
    }

    public Response indexGeneration(String indexId, BigInteger generation)
            throws ClientException, ApiException {
        return execute(Endpoint.indexGeneration(indexId, generation), (byte[]) null,
                RequestOptions.defaults());
    }

    public Response indexGeneration(String indexId, String generation)
            throws ClientException, ApiException {
        return execute(Endpoint.indexGeneration(indexId, generation), (byte[]) null,
                RequestOptions.defaults());
    }

    public Response activateIndexGeneration(String indexId, String idempotencyKey,
            String jsonBody) throws ClientException, ApiException {
        return indexMutation(Endpoint.activateIndexGeneration(indexId), idempotencyKey, jsonBody);
    }

    public Response rollbackIndexGeneration(String indexId, String idempotencyKey,
            String jsonBody) throws ClientException, ApiException {
        return indexMutation(Endpoint.rollbackIndexGeneration(indexId), idempotencyKey, jsonBody);
    }

    public Response reclaimIndexGenerations(String indexId, String idempotencyKey,
            String jsonBody) throws ClientException, ApiException {
        return indexMutation(Endpoint.reclaimIndexGenerations(indexId), idempotencyKey, jsonBody);
    }

    private Response indexMutation(Endpoint endpoint, String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(endpoint, jsonBody, RequestOptions.idempotent(idempotencyKey));
    }

    public Response query(String jsonBody) throws ClientException, ApiException {
        return execute(Endpoint.query(), jsonBody, RequestOptions.defaults());
    }

    public Response querySql(String jsonBody) throws ClientException, ApiException {
        return execute(Endpoint.querySql(), jsonBody, RequestOptions.defaults());
    }

    public Response queryPage(String jsonBody) throws ClientException, ApiException {
        return execute(Endpoint.queryPage(), jsonBody, RequestOptions.defaults());
    }

    public SchemaCatalogPage schemaPage(SchemaCatalogKind kind, SchemaPageRequest request)
            throws ClientException, ApiException {
        return schemaPage(kind, request, RequestOptions.defaults());
    }
    public SchemaCatalogPage schemaPage(SchemaCatalogKind kind, SchemaPageRequest request,
            RequestOptions options) throws ClientException, ApiException {
        SchemaPageRequest snapshot = SchemaPageCodec.validated(request);
        Response response = execute(Endpoint.schemaPage(kind, snapshot), (byte[]) null, options);
        return SchemaPageCodec.parse(response.getBody(), kind, snapshot);
    }
    public SchemaCatalogPage contextPage(SchemaPageRequest request)
            throws ClientException, ApiException {
        return schemaPage(SchemaCatalogKind.CONTEXT, request);
    }
    public SchemaCatalogPage shapeSetPage(SchemaPageRequest request)
            throws ClientException, ApiException {
        return schemaPage(SchemaCatalogKind.SHAPE_SET, request);
    }
    public SchemaCatalogPage ontologyPage(SchemaPageRequest request)
            throws ClientException, ApiException {
        return schemaPage(SchemaCatalogKind.ONTOLOGY, request);
    }
    public SchemaCatalogPage projectionSetPage(SchemaPageRequest request)
            throws ClientException, ApiException {
        return schemaPage(SchemaCatalogKind.PROJECTION_SET, request);
    }

    public SemanticDerivedPage semanticDerivedPage(String documentId,
            SemanticDerivedPageRequest request) throws ClientException, ApiException {
        return semanticDerivedPage(documentId, request, RequestOptions.defaults());
    }
    public SemanticDerivedPage semanticDerivedPage(String documentId,
            SemanticDerivedPageRequest request, RequestOptions options)
            throws ClientException, ApiException {
        SemanticDerivedPageRequest snapshot = SemanticPageCodec.validated(request);
        Response response = execute(Endpoint.semanticDerivedPage(documentId, snapshot),
                (byte[]) null, options);
        return SemanticPageCodec.parseDerived(response.getBody(), documentId, snapshot);
    }
    public ProjectionRowsPage projectionRowsPage(String projectionSetId,
            ProjectionRowsPageRequest request) throws ClientException, ApiException {
        return projectionRowsPage(projectionSetId, request, RequestOptions.defaults());
    }
    public ProjectionRowsPage projectionRowsPage(String projectionSetId,
            ProjectionRowsPageRequest request, RequestOptions options)
            throws ClientException, ApiException {
        ProjectionRowsPageRequest snapshot = SemanticPageCodec.validated(request);
        Response response = execute(Endpoint.projectionRowsPage(projectionSetId, snapshot),
                (byte[]) null, options);
        return SemanticPageCodec.parseProjection(response.getBody(), projectionSetId, snapshot);
    }

    public QueryAuditReadPage queryAuditHistory(QueryAuditReadRequest request, String expectedTenant)
            throws ClientException, ApiException {
        return queryAuditHistory(request, expectedTenant, RequestOptions.defaults());
    }
    public QueryAuditReadPage queryAuditHistory(QueryAuditReadRequest request, String expectedTenant,
            RequestOptions options) throws ClientException, ApiException {
        QueryAuditCodec.expectedTenant(expectedTenant);
        QueryAuditReadRequest snapshot = QueryAuditCodec.validated(request);
        Response response = execute(Endpoint.queryAuditHistory(snapshot), (byte[]) null, options);
        return QueryAuditCodec.parse(response.getBody(), config.maxResponseBytes(), snapshot, expectedTenant);
    }

    public RetentionGenerationsResponse retentionGenerations(RetentionGenerationsRequest request)
            throws ClientException, ApiException {
        return retentionGenerations(request, RequestOptions.defaults());
    }
    public RetentionGenerationsResponse retentionGenerations(RetentionGenerationsRequest request, RequestOptions options)
            throws ClientException, ApiException {
        RetentionGenerationsRequest snapshot = request == null ? RetentionGenerationsRequest.defaults() : request;
        Response response = execute(Endpoint.retentionGenerations(snapshot), (byte[]) null, options);
        return RetentionCodec.page(JsonObjectParser.parseExact(response.getBody()), snapshot);
    }
    public RetentionGenerationMetadata retentionGeneration(BigInteger generation, RetentionReadRequest request)
            throws ClientException, ApiException {
        return retentionGeneration(generation, request, RequestOptions.defaults());
    }
    public RetentionGenerationMetadata retentionGeneration(String generation, RetentionReadRequest request)
            throws ClientException, ApiException {
        return retentionGeneration(RetentionCodec.generation(generation), request, RequestOptions.defaults());
    }
    public RetentionGenerationMetadata retentionGeneration(String generation, RetentionReadRequest request, RequestOptions options)
            throws ClientException, ApiException {
        return retentionGeneration(RetentionCodec.generation(generation), request, options);
    }
    public RetentionGenerationMetadata retentionGeneration(BigInteger generation, RetentionReadRequest request, RequestOptions options)
            throws ClientException, ApiException {
        Response response = execute(Endpoint.retentionGeneration(generation, request), (byte[]) null, options);
        RetentionGenerationMetadata result = RetentionCodec.metadata(JsonObjectParser.parseExact(response.getBody()));
        if (!generation.equals(result.generation())) { throw RetentionCodec.protocol(); }
        return result;
    }
    public RetentionHealthResponse retentionHealth(RetentionReadRequest request) throws ClientException, ApiException {
        return retentionHealth(request, RequestOptions.defaults());
    }
    public RetentionHealthResponse retentionHealth(RetentionReadRequest request, RequestOptions options)
            throws ClientException, ApiException {
        Response response = execute(Endpoint.retentionHealth(request), (byte[]) null, options);
        return RetentionCodec.health(JsonObjectParser.parseExact(response.getBody()));
    }

    public RetentionCatchUpSessionResponse catchUpRetentionGeneration(RetentionCatchUpRequest request) throws ClientException, ApiException {
        return catchUpRetentionGeneration(request,RequestOptions.defaults());
    }
    public RetentionCatchUpSessionResponse catchUpRetentionGeneration(RetentionCatchUpRequest request, RequestOptions options) throws ClientException, ApiException {
        return RetentionCatchUpCodec.response(execute(Endpoint.retentionCatchUp(),RetentionCatchUpCodec.prepare(request),options).getBody(),null,request);
    }
    public RetentionCatchUpSessionResponse retentionCatchUpStatus(RetentionCatchUpSessionRequest request) throws ClientException, ApiException {
        return retentionCatchUpStatus(request,RequestOptions.defaults());
    }
    public RetentionCatchUpSessionResponse retentionCatchUpStatus(RetentionCatchUpSessionRequest request, RequestOptions options) throws ClientException, ApiException {
        byte[] body = execute(Endpoint.retentionCatchUpStatus(),RetentionCatchUpCodec.command(request),options).getBody();
        return RetentionCatchUpCodec.response(body,request.session(),null);
    }
    public RetentionCatchUpSessionResponse advanceRetentionCatchUpSession(RetentionCatchUpSessionRequest request) throws ClientException, ApiException {
        return advanceRetentionCatchUpSession(request,RequestOptions.defaults());
    }
    public RetentionCatchUpSessionResponse advanceRetentionCatchUpSession(RetentionCatchUpSessionRequest request, RequestOptions options) throws ClientException, ApiException {
        byte[] body = execute(Endpoint.retentionCatchUpAdvance(),RetentionCatchUpCodec.command(request),options).getBody();
        return RetentionCatchUpCodec.response(body,request.session(),null);
    }
    public RetentionCatchUpResponse refreshRetentionCatchUpSession(RetentionCatchUpSessionRequest request) throws ClientException, ApiException {
        return refreshRetentionCatchUpSession(request,RequestOptions.defaults());
    }
    public RetentionCatchUpResponse refreshRetentionCatchUpSession(RetentionCatchUpSessionRequest request, RequestOptions options) throws ClientException, ApiException {
        byte[] body = execute(Endpoint.retentionCatchUpRefresh(),RetentionCatchUpCodec.command(request),options).getBody();
        return RetentionCatchUpCodec.refresh(body);
    }
    public RetentionCatchUpCancelled cancelRetentionCatchUpSession(RetentionCatchUpSessionRequest request) throws ClientException, ApiException {
        return cancelRetentionCatchUpSession(request,RequestOptions.defaults());
    }
    public RetentionCatchUpCancelled cancelRetentionCatchUpSession(RetentionCatchUpSessionRequest request, RequestOptions options) throws ClientException, ApiException {
        byte[] body = execute(Endpoint.retentionCatchUpCancel(),RetentionCatchUpCodec.command(request),options).getBody();
        return RetentionCatchUpCodec.cancel(body);
    }
    public RetentionWriteResponse activateRetentionCatchUpSession(RetentionCatchUpSessionSwitchRequest request, String key) throws ClientException, ApiException {
        return activateRetentionCatchUpSession(request,RequestOptions.idempotent(key));
    }
    public RetentionWriteResponse activateRetentionCatchUpSession(RetentionCatchUpSessionSwitchRequest request, RequestOptions options) throws ClientException, ApiException {
        byte[] command = RetentionCatchUpCodec.switchCommand(request,false);
        RetentionWriteCodec.options(options);
        return RetentionCatchUpCodec.switched(execute(Endpoint.retentionCatchUpActivate(),command,options).getBody(),request);
    }
    public RetentionWriteResponse rollbackRetentionCatchUpSession(RetentionCatchUpSessionSwitchRequest request, String key) throws ClientException, ApiException {
        return rollbackRetentionCatchUpSession(request,RequestOptions.idempotent(key));
    }
    public RetentionWriteResponse rollbackRetentionCatchUpSession(RetentionCatchUpSessionSwitchRequest request, RequestOptions options) throws ClientException, ApiException {
        byte[] command = RetentionCatchUpCodec.switchCommand(request,true);
        RetentionWriteCodec.options(options);
        return RetentionCatchUpCodec.switched(execute(Endpoint.retentionCatchUpRollback(),command,options).getBody(),request);
    }

    public RetentionScrubResponse scrubRetentionGeneration(BigInteger generation) throws ClientException, ApiException {
        return scrubRetentionGeneration(generation, null, RequestOptions.defaults());
    }
    public RetentionScrubResponse scrubRetentionGeneration(String generation) throws ClientException, ApiException {
        return scrubRetentionGeneration(RetentionCodec.generation(generation));
    }
    public RetentionScrubResponse scrubRetentionGeneration(BigInteger generation, RetentionScrubRequest request)
            throws ClientException, ApiException {
        return scrubRetentionGeneration(generation, request, RequestOptions.defaults());
    }
    public RetentionScrubResponse scrubRetentionGeneration(String generation, RetentionScrubRequest request)
            throws ClientException, ApiException {
        return scrubRetentionGeneration(RetentionCodec.generation(generation), request);
    }
    public RetentionScrubResponse scrubRetentionGeneration(String generation, RetentionScrubRequest request, RequestOptions options)
            throws ClientException, ApiException {
        return scrubRetentionGeneration(RetentionCodec.generation(generation), request, options);
    }
    public RetentionScrubResponse scrubRetentionGeneration(BigInteger generation, RetentionScrubRequest request, RequestOptions options)
            throws ClientException, ApiException {
        Endpoint endpoint = Endpoint.retentionScrub(generation);
        RetentionScrubRequest snapshot = request == null ? RetentionScrubRequest.defaults() : request;
        Response response = execute(endpoint, RetentionScrubCodec.command(snapshot), options);
        return RetentionScrubCodec.proof(response.getBody(), generation, snapshot.limits());
    }

    public RetentionReclamationPlanResponse planRetentionReclamation(RetentionReclamationPlanRequest request) throws ClientException, ApiException {
        return planRetentionReclamation(request,RequestOptions.defaults());
    }
    public RetentionReclamationPlanResponse planRetentionReclamation(RetentionReclamationPlanRequest request,RequestOptions options) throws ClientException, ApiException {
        return RetentionReclamationPlanCodec.page(execute(Endpoint.retentionReclamationPlan(request),RetentionReclamationPlanCodec.command(request),options).getBody(),request);
    }
    public RetentionTerminalHttpResponse reclaimRetentionGenerations(RetentionReclaimRequest request,String key) throws ClientException, ApiException {
        return reclaimRetentionGenerations(request,RequestOptions.idempotent(key));
    }
    public RetentionTerminalHttpResponse reclaimRetentionGenerations(RetentionReclaimRequest request,RequestOptions options) throws ClientException, ApiException {
        if(request==null || request.minimumRetiredCommits()==null) { throw RawJsonObject.invalid(); }
        RetentionWriteCodec.options(options);
        return RetentionTerminalCodec.response(execute(Endpoint.retentionReclaim(),request.toJson().getBytes(StandardCharsets.UTF_8),options).getBody(),RetentionTerminalKind.RECLAIM_RETIRED,request.generations());
    }
    public RetentionTerminalHttpResponse discardFailedRetentionGenerations(RetentionDiscardFailedRequest request,String key) throws ClientException, ApiException {
        return discardFailedRetentionGenerations(request,RequestOptions.idempotent(key));
    }
    public RetentionTerminalHttpResponse discardFailedRetentionGenerations(RetentionDiscardFailedRequest request,RequestOptions options) throws ClientException, ApiException {
        if(request==null) { throw RawJsonObject.invalid(); }
        RetentionWriteCodec.options(options);
        return RetentionTerminalCodec.response(execute(Endpoint.retentionDiscardFailed(),request.toJson().getBytes(StandardCharsets.UTF_8),options).getBody(),RetentionTerminalKind.DISCARD_FAILED,request.generations());
    }

    public RetentionWriteResponse registerRetentionGeneration(RetentionRegisterRequest request, String key)
            throws ClientException, ApiException {
        return registerRetentionGeneration(request, RequestOptions.idempotent(key));
    }
    public RetentionWriteResponse registerRetentionGeneration(RetentionRegisterRequest request, RequestOptions options)
            throws ClientException, ApiException {
        return retentionWrite(Endpoint.retentionRegister(), RetentionWriteCodec.register(request), options,
                RetentionLifecycleState.BUILDING, null);
    }
    public RetentionWriteResponse buildRetentionGeneration(BigInteger generation, RetentionBuildRequest request, String key)
            throws ClientException, ApiException {
        return buildRetentionGeneration(generation, request, RequestOptions.idempotent(key));
    }
    public RetentionWriteResponse buildRetentionGeneration(BigInteger generation, RetentionBuildRequest request, RequestOptions options)
            throws ClientException, ApiException {
        return retentionWrite(Endpoint.retentionBuild(generation), RetentionWriteCodec.build(request), options,
                RetentionLifecycleState.READY, generation);
    }
    public RetentionWriteResponse buildRetentionGeneration(String generation, RetentionBuildRequest request, String key)
            throws ClientException, ApiException {
        return buildRetentionGeneration(RetentionCodec.generation(generation), request, key);
    }
    public RetentionWriteResponse buildRetentionGeneration(String generation, RetentionBuildRequest request, RequestOptions options)
            throws ClientException, ApiException {
        return buildRetentionGeneration(RetentionCodec.generation(generation), request, options);
    }
    public RetentionWriteResponse failRetentionGeneration(BigInteger generation, RetentionFailRequest request, String key)
            throws ClientException, ApiException {
        return failRetentionGeneration(generation, request, RequestOptions.idempotent(key));
    }
    public RetentionWriteResponse failRetentionGeneration(BigInteger generation, RetentionFailRequest request, RequestOptions options)
            throws ClientException, ApiException {
        return retentionWrite(Endpoint.retentionFail(generation), RetentionWriteCodec.fail(request), options,
                RetentionLifecycleState.FAILED, generation);
    }
    public RetentionWriteResponse failRetentionGeneration(String generation, RetentionFailRequest request, String key)
            throws ClientException, ApiException {
        return failRetentionGeneration(RetentionCodec.generation(generation), request, key);
    }
    public RetentionWriteResponse failRetentionGeneration(String generation, RetentionFailRequest request, RequestOptions options)
            throws ClientException, ApiException {
        return failRetentionGeneration(RetentionCodec.generation(generation), request, options);
    }
    public RetentionWriteResponse activateRetentionGeneration(BigInteger generation, RetentionSwitchRequest request, String key)
            throws ClientException, ApiException {
        return activateRetentionGeneration(generation, request, RequestOptions.idempotent(key));
    }
    public RetentionWriteResponse activateRetentionGeneration(BigInteger generation, RetentionSwitchRequest request, RequestOptions options)
            throws ClientException, ApiException {
        return retentionWrite(Endpoint.retentionActivate(generation), RetentionSwitchCodec.command(generation, request, false),
                options, RetentionLifecycleState.ACTIVE, generation);
    }
    public RetentionWriteResponse activateRetentionGeneration(String generation, RetentionSwitchRequest request, String key)
            throws ClientException, ApiException {
        return activateRetentionGeneration(RetentionCodec.generation(generation), request, key);
    }
    public RetentionWriteResponse activateRetentionGeneration(String generation, RetentionSwitchRequest request, RequestOptions options)
            throws ClientException, ApiException {
        return activateRetentionGeneration(RetentionCodec.generation(generation), request, options);
    }
    public RetentionWriteResponse rollbackRetentionGeneration(BigInteger generation, RetentionSwitchRequest request, String key)
            throws ClientException, ApiException {
        return rollbackRetentionGeneration(generation, request, RequestOptions.idempotent(key));
    }
    public RetentionWriteResponse rollbackRetentionGeneration(BigInteger generation, RetentionSwitchRequest request, RequestOptions options)
            throws ClientException, ApiException {
        return retentionWrite(Endpoint.retentionRollback(generation), RetentionSwitchCodec.command(generation, request, true),
                options, RetentionLifecycleState.ACTIVE, generation);
    }
    public RetentionWriteResponse rollbackRetentionGeneration(String generation, RetentionSwitchRequest request, String key)
            throws ClientException, ApiException {
        return rollbackRetentionGeneration(RetentionCodec.generation(generation), request, key);
    }
    public RetentionWriteResponse rollbackRetentionGeneration(String generation, RetentionSwitchRequest request, RequestOptions options)
            throws ClientException, ApiException {
        return rollbackRetentionGeneration(RetentionCodec.generation(generation), request, options);
    }
    private RetentionWriteResponse retentionWrite(Endpoint endpoint, byte[] body, RequestOptions options,
            RetentionLifecycleState state, BigInteger generation) throws ClientException, ApiException {
        RetentionWriteCodec.options(options);
        return RetentionWriteCodec.receipt(execute(endpoint, body, options).getBody(), state, generation);
    }

    public Response graphRag(String jsonBody) throws ClientException, ApiException {
        return execute(Endpoint.graphRag(), jsonBody, RequestOptions.defaults());
    }

    public Response verifyAnswer(String jsonBody) throws ClientException, ApiException {
        return execute(Endpoint.verifyAnswer(), jsonBody, RequestOptions.defaults());
    }

    public Response upsertResource(String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(Endpoint.upsertResource(), jsonBody, RequestOptions.idempotent(idempotencyKey));
    }

    public Response getResource(String id, Long snapshotSeq) throws ClientException, ApiException {
        return execute(Endpoint.getResource(id, snapshotSeq), (byte[]) null, RequestOptions.defaults());
    }

    public Response deleteResource(String id, String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(Endpoint.deleteResource(id), jsonBody, RequestOptions.idempotent(idempotencyKey));
    }

    public Response searchResources(String jsonBody) throws ClientException, ApiException {
        return execute(Endpoint.searchResources(), jsonBody, RequestOptions.defaults());
    }

    public Response upsertMemory(String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(Endpoint.upsertMemory(), jsonBody, RequestOptions.idempotent(idempotencyKey));
    }

    public Response listMemories(String agentId) throws ClientException, ApiException {
        return execute(Endpoint.listMemories(agentId), (byte[]) null, RequestOptions.defaults());
    }

    public Response searchMemories(String jsonBody) throws ClientException, ApiException {
        return execute(Endpoint.searchMemories(), jsonBody, RequestOptions.defaults());
    }

    public Response reapExpiredMemories(String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(
                Endpoint.reapExpiredMemories(),
                jsonBody,
                RequestOptions.idempotent(idempotencyKey));
    }

    public Response reapRetainedArtifacts(String jsonBody) throws ClientException, ApiException {
        return execute(Endpoint.reapRetainedArtifacts(), jsonBody, RequestOptions.defaults());
    }

    public Response getDeletionRecord(String id) throws ClientException, ApiException {
        return execute(Endpoint.getDeletionRecord(id), (byte[]) null, RequestOptions.defaults());
    }

    public Response establishDeletionHold(String id, String approvalBearerToken, String jsonBody)
            throws ClientException, ApiException {
        return execute(Endpoint.establishDeletionHold(id), jsonBody, RequestOptions.approved(approvalBearerToken));
    }

    public Response releaseDeletionHold(String id, String approvalBearerToken, String jsonBody)
            throws ClientException, ApiException {
        return execute(Endpoint.releaseDeletionHold(id), jsonBody, RequestOptions.approved(approvalBearerToken));
    }

    public Response deleteMemory(String id, String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(Endpoint.deleteMemory(id), jsonBody, RequestOptions.idempotent(idempotencyKey));
    }

    public Response recordMemoryFeedback(String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(
                Endpoint.recordMemoryFeedback(),
                jsonBody,
                RequestOptions.idempotent(idempotencyKey));
    }

    public Response recordReviewedMemoryFeedback(String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(
                Endpoint.recordReviewedMemoryFeedback(),
                jsonBody,
                RequestOptions.idempotent(idempotencyKey));
    }

    public Response searchMemoryFeedback(String jsonBody)
            throws ClientException, ApiException {
        return execute(Endpoint.searchMemoryFeedback(), jsonBody, RequestOptions.defaults());
    }

    public Response getMemoryFeedback(String id)
            throws ClientException, ApiException {
        return execute(Endpoint.getMemoryFeedback(id), (byte[]) null, RequestOptions.defaults());
    }

    public Response adjudicateMemoryFeedback(String id, String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(
                Endpoint.adjudicateMemoryFeedback(id),
                jsonBody,
                RequestOptions.idempotent(idempotencyKey));
    }

    public Response getMemoryFeedbackAdjudication(String id)
            throws ClientException, ApiException {
        return execute(
                Endpoint.getMemoryFeedbackAdjudication(id),
                (byte[]) null,
                RequestOptions.defaults());
    }

    public Response searchMemoryFeedbackAdjudications(String id, String jsonBody)
            throws ClientException, ApiException {
        return execute(
                Endpoint.searchMemoryFeedbackAdjudications(id),
                jsonBody,
                RequestOptions.defaults());
    }

    public Response consolidateMemory(String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(
                Endpoint.consolidateMemory(),
                jsonBody,
                RequestOptions.idempotent(idempotencyKey));
    }

    public Response getMemoryConsolidation(String id)
            throws ClientException, ApiException {
        return execute(Endpoint.getMemoryConsolidation(id), (byte[]) null, RequestOptions.defaults());
    }

    public Response outbox(String consumer, Long afterSeq, Integer limit)
            throws ClientException, ApiException {
        return execute(Endpoint.outbox(consumer, afterSeq, limit), (byte[]) null, RequestOptions.defaults());
    }

    public Response ackOutbox(String idempotencyKey, String jsonBody)
            throws ClientException, ApiException {
        return execute(Endpoint.ackOutbox(), jsonBody, RequestOptions.idempotent(idempotencyKey));
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) { transport.close(); }
    }

    @Override
    public String toString() {
        return "CogniviumClient{config=" + config + '}';
    }

    private void validateRequest(Endpoint endpoint, byte[] body, RequestOptions options)
            throws ClientException {
        if (endpoint.bodyPolicy() == Endpoint.BodyPolicy.REQUIRED && body == null) {
            throw invalid("this endpoint requires a JSON body");
        }
        if (endpoint.bodyPolicy() == Endpoint.BodyPolicy.FORBIDDEN && body != null) {
            throw invalid("this endpoint does not accept a body");
        }
        String key = options.idempotencyKey();
        if (endpoint.requiresIdempotency() && key == null) {
            throw invalid("this endpoint requires an idempotency key");
        }
        if (!endpoint.requiresIdempotency() && key != null) {
            throw invalid("idempotency key is not accepted by this endpoint");
        }
        if (key != null && (key.isEmpty()
                || key.getBytes(StandardCharsets.UTF_8).length > MAX_IDEMPOTENCY_KEY_BYTES
                || containsControl(key))) {
            throw invalid("idempotency key must be 1..=512 bytes without controls");
        }
        String approval = options.approvalBearerToken();
        if (approval != null && !BearerCredentials.valid(approval)) {
            throw invalid("approval bearer token must contain 8..=16384 bytes from the portable credential alphabet");
        }
        if (endpoint.requiresApproval() && approval == null) {
            throw invalid("this endpoint requires an approval bearer token");
        }
        if (!endpoint.requiresApproval() && approval != null) {
            throw invalid("approval bearer token is not accepted by this endpoint");
        }
        if (options.timeoutMillis() < 0 || options.timeoutMillis() > config.requestTimeoutMillis()) {
            throw invalid("request timeout must not exceed the configured client timeout");
        }
    }

    private int effectiveTimeout(RequestOptions options) {
        return options.timeoutMillis() == 0 ? config.requestTimeoutMillis() : options.timeoutMillis();
    }

    private static ApiException apiError(int status, byte[] body) throws ClientException {
        String json = decodeUtf8(body);
        Map<String, Object> object = JsonObjectParser.parse(json);
        String code = requiredString(object, "code");
        String message = requiredString(object, "message");
        String traceId = requiredString(object, "trace_id");
        Object retry = object.get("retryable");
        if (!(retry instanceof Boolean)) {
            throw new ClientException(ClientException.Kind.PROTOCOL,
                    "error retryable field must be boolean");
        }
        Map<String, String> details = new LinkedHashMap<String, String>();
        Object rawDetails = object.get("details");
        if (rawDetails != null) {
            if (!(rawDetails instanceof Map)) {
                throw new ClientException(ClientException.Kind.PROTOCOL,
                        "error details field must be an object");
            }
            @SuppressWarnings("unchecked")
            Map<String, Object> values = (Map<String, Object>) rawDetails;
            for (Map.Entry<String, Object> entry : values.entrySet()) {
                if (!(entry.getValue() instanceof String)) {
                    throw new ClientException(ClientException.Kind.PROTOCOL,
                            "error detail values must be strings");
                }
                details.put(entry.getKey(), (String) entry.getValue());
            }
        }
        return new ApiException(status, code, ((Boolean) retry).booleanValue(), message,
                traceId, Collections.unmodifiableMap(details), body);
    }

    private static String requiredString(Map<String, Object> object, String field)
            throws ClientException {
        Object value = object.get(field);
        if (!(value instanceof String) || ((String) value).isEmpty()) {
            throw new ClientException(ClientException.Kind.PROTOCOL,
                    "error " + field + " field must be a non-empty string");
        }
        return (String) value;
    }

    static String decodeUtf8(byte[] input) throws ClientException {
        try {
            CharBuffer decoded = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(input));
            return decoded.toString();
        } catch (CharacterCodingException error) {
            throw new ClientException(ClientException.Kind.PROTOCOL,
                    "response is not valid UTF-8", error);
        }
    }

    private static long millisToNanos(int millis) throws ClientException {
        try {
            return Math.multiplyExact((long) millis, 1000000L);
        } catch (ArithmeticException error) {
            throw invalid("request timeout overflow");
        }
    }

    private static String mediaType(String value) {
        if (value == null) {
            return "";
        }
        int separator = value.indexOf(';');
        return (separator < 0 ? value : value.substring(0, separator)).trim().toLowerCase(java.util.Locale.ROOT);
    }

    private static boolean containsControl(String value) {
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (current < 0x20 || current == 0x7f) {
                return true;
            }
        }
        return false;
    }

    private static ClientException invalid(String message) {
        return new ClientException(ClientException.Kind.INVALID_REQUEST, message);
    }
}
