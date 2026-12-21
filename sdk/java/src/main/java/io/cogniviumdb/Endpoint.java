package io.cogniviumdb;

import java.io.ByteArrayOutputStream;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public final class Endpoint {
    enum BodyPolicy {
        REQUIRED,
        FORBIDDEN
    }

    private static final int MAX_PATH_SEGMENT_BYTES = 4096;
    private static final int MAX_QUERY_VALUE_BYTES = 16 * 1024;

    private final String method;
    private final String pathAndQuery;
    private final boolean requiresIdempotency;
    private final boolean requiresApproval;
    private final BodyPolicy bodyPolicy;
    private final int maxResponseBytes;

    private Endpoint(String method, String pathAndQuery, boolean requiresIdempotency, boolean requiresApproval, BodyPolicy bodyPolicy) {
        this(method, pathAndQuery, requiresIdempotency, requiresApproval, bodyPolicy, 0);
    }

    private Endpoint(String method, String pathAndQuery, boolean requiresIdempotency, boolean requiresApproval, BodyPolicy bodyPolicy, int cap) {
        this.method = method;
        this.pathAndQuery = pathAndQuery;
        this.requiresIdempotency = requiresIdempotency;
        this.requiresApproval = requiresApproval;
        this.bodyPolicy = bodyPolicy;
        this.maxResponseBytes = cap;
    }

    public static Endpoint retentionGenerations(RetentionGenerationsRequest request) throws ClientException {
        return RetentionCodec.generationsEndpoint(request);
    }
    public static Endpoint retentionGeneration(BigInteger generation, RetentionReadRequest request) throws ClientException {
        return RetentionCodec.generationEndpoint(generation, request);
    }
    public static Endpoint retentionGeneration(String generation, RetentionReadRequest request) throws ClientException {
        return RetentionCodec.generationEndpoint(RetentionCodec.generation(generation), request);
    }
    public static Endpoint retentionHealth(RetentionReadRequest request) throws ClientException {
        return RetentionCodec.healthEndpoint(request);
    }
    public static Endpoint queryAuditHistory(QueryAuditReadRequest request) throws ClientException {
        return QueryAuditCodec.endpoint(request);
    }
    static Endpoint queryAuditRead(String path) {
        return new Endpoint("GET", path, false, false, BodyPolicy.FORBIDDEN);
    }
    public static Endpoint schemaPage(SchemaCatalogKind kind, SchemaPageRequest request)
            throws ClientException {
        return SchemaPageCodec.endpoint(kind, request);
    }
    static Endpoint schemaPageRead(String path, int cap) {
        return new Endpoint("GET", path, false, false, BodyPolicy.FORBIDDEN, cap);
    }
    public static Endpoint semanticDerivedPage(String documentId,
            SemanticDerivedPageRequest request) throws ClientException {
        return SemanticPageCodec.derivedEndpoint(documentId, request);
    }
    public static Endpoint projectionRowsPage(String projectionSetId,
            ProjectionRowsPageRequest request) throws ClientException {
        return SemanticPageCodec.projectionEndpoint(projectionSetId, request);
    }
    static Endpoint semanticPageRead(String path, int cap) {
        return new Endpoint("GET", path, false, false, BodyPolicy.FORBIDDEN, cap);
    }
    static Endpoint retentionRead(String path, int cap) {
        return new Endpoint("GET", path, false, false, BodyPolicy.FORBIDDEN, cap);
    }
    public static Endpoint retentionRegister() {
        return retentionWrite("/v1/retention/generations");
    }
    public static Endpoint retentionCatchUp() { return retentionCatchUp("",false); }
    public static Endpoint retentionCatchUpStatus() { return retentionCatchUp("/status",false); }
    public static Endpoint retentionCatchUpAdvance() { return retentionCatchUp("/advance",false); }
    public static Endpoint retentionCatchUpActivate() { return retentionCatchUp("/activate",true); }
    public static Endpoint retentionCatchUpRollback() { return retentionCatchUp("/rollback",true); }
    public static Endpoint retentionCatchUpRefresh() { return retentionCatchUp("/refresh",false); }
    public static Endpoint retentionCatchUpCancel() { return retentionCatchUp("/cancel",false); }
    private static Endpoint retentionCatchUp(String suffix, boolean keyed) {
        return new Endpoint("POST","/v1/retention/catch-up"+suffix,keyed,false,BodyPolicy.REQUIRED,4096);
    }
    public static Endpoint retentionReclamationPlan(RetentionReclamationPlanRequest request) throws ClientException {
        RetentionReclamationPlanCodec.validate(request);
        return new Endpoint("POST","/v1/retention/reclamation-plan",false,false,BodyPolicy.REQUIRED,request.maximumOutputBytes());
    }
    public static Endpoint retentionReclaim() { return new Endpoint("POST","/v1/retention/reclaim",true,false,BodyPolicy.REQUIRED,8192); }
    public static Endpoint retentionDiscardFailed() { return new Endpoint("POST","/v1/retention/discard-failed",true,false,BodyPolicy.REQUIRED,8192); }
    public static Endpoint retentionScrub(BigInteger generation) throws ClientException {
        return new Endpoint("POST", "/v1/retention/generations/" + RetentionCodec.generation(generation) + "/scrub",
                false, false, BodyPolicy.REQUIRED, 4096);
    }
    public static Endpoint retentionScrub(String generation) throws ClientException {
        return retentionScrub(RetentionCodec.generation(generation));
    }
    public static Endpoint retentionBuild(BigInteger generation) throws ClientException {
        return retentionWrite("/v1/retention/generations/" + RetentionCodec.generation(generation) + "/build");
    }
    public static Endpoint retentionFail(BigInteger generation) throws ClientException {
        return retentionWrite("/v1/retention/generations/" + RetentionCodec.generation(generation) + "/fail");
    }
    public static Endpoint retentionActivate(BigInteger generation) throws ClientException {
        return retentionWrite("/v1/retention/generations/" + RetentionCodec.generation(generation) + "/activate");
    }
    public static Endpoint retentionRollback(BigInteger generation) throws ClientException {
        return retentionWrite("/v1/retention/generations/" + RetentionCodec.generation(generation) + "/rollback");
    }
    private static Endpoint retentionWrite(String path) {
        return new Endpoint("POST", path, true, false, BodyPolicy.REQUIRED, 4096);
    }
    int maxResponseBytes() { return maxResponseBytes; }

    public static Endpoint ingest() {
        return fixed("POST", "/v1/knowledge/external-observations", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint graphRag() {
        return fixed("POST", "/v1/retrieval/graph-rag", false, BodyPolicy.REQUIRED);
    }

    public static Endpoint buildIndexGeneration() {
        return fixed("POST", "/v1/indexes/generations", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint activeIndexGeneration(String indexId) throws ClientException {
        return indexEndpoint(indexId, "active-generation", "GET", false, BodyPolicy.FORBIDDEN);
    }

    public static Endpoint indexGeneration(String indexId, BigInteger generation) throws ClientException {
        return indexEndpoint(indexId, "generations/" + RetentionCodec.generation(generation),
                "GET", false, BodyPolicy.FORBIDDEN);
    }

    public static Endpoint indexGeneration(String indexId, String generation) throws ClientException {
        return indexGeneration(indexId, RetentionCodec.generation(generation));
    }

    public static Endpoint activateIndexGeneration(String indexId) throws ClientException {
        return indexEndpoint(indexId, "activate", "POST", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint rollbackIndexGeneration(String indexId) throws ClientException {
        return indexEndpoint(indexId, "rollback", "POST", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint reclaimIndexGenerations(String indexId) throws ClientException {
        return indexEndpoint(indexId, "reclaim", "POST", true, BodyPolicy.REQUIRED);
    }

    private static Endpoint indexEndpoint(String indexId, String suffix, String method,
            boolean keyed, BodyPolicy policy) throws ClientException {
        return fixed(method, "/v1/indexes/" + encode(indexId, MAX_PATH_SEGMENT_BYTES, "index ID")
                + "/" + suffix, keyed, policy);
    }

    public static Endpoint verifyAnswer() {
        return fixed("POST", "/v1/knowledge/verify-answer", false, BodyPolicy.REQUIRED);
    }

    public static Endpoint batchTransitionClaims() {
        return fixed("POST", "/v1/knowledge/claims/batch-transitions", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint openContradiction() {
        return fixed("POST", "/v1/knowledge/contradictions", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint resolveContradiction(String id) throws ClientException {
        return fixed("POST", "/v1/knowledge/contradictions/" + encode(id, MAX_PATH_SEGMENT_BYTES, "contradiction ID") + "/resolutions", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint getContradiction(String id, Long snapshotSeq) throws ClientException {
        String path = "/v1/knowledge/contradictions/" + encode(id, MAX_PATH_SEGMENT_BYTES, "contradiction ID");
        if (snapshotSeq != null) {
            if (snapshotSeq.longValue() < 0L) {
                throw invalid("snapshot sequence must not be negative");
            }
            path += "?snapshot_seq=" + snapshotSeq;
        }
        return fixed("GET", path, false, BodyPolicy.FORBIDDEN);
    }

    public static Endpoint contradictionsForClaim(String claimId, boolean includeResolved, String after, int maxRows) throws ClientException {
        if (maxRows < 1 || maxRows > 256) {
            throw invalid("contradiction max_rows must be within 1..256");
        }
        String path = "/v1/knowledge/contradictions?claim_id=" + encode(claimId, MAX_QUERY_VALUE_BYTES, "Claim ID")
            + "&include_resolved=" + includeResolved + "&max_rows=" + maxRows;
        if (after != null && !after.isEmpty()) {
            path += "&after=" + encode(after, MAX_QUERY_VALUE_BYTES, "contradiction cursor");
        }
        return fixed("GET", path, false, BodyPolicy.FORBIDDEN);
    }

    public static Endpoint query() {
        return fixed("POST", "/v1/query", false, BodyPolicy.REQUIRED);
    }

    public static Endpoint querySql() {
        return fixed("POST", "/v1/query/sql", false, BodyPolicy.REQUIRED);
    }

    public static Endpoint queryPage() {
        return fixed("POST", "/v1/query/pages", false, BodyPolicy.REQUIRED);
    }

    public static Endpoint upsertResource() {
        return fixed("POST", "/v1/resources", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint getResource(String id, Long snapshotSeq) throws ClientException {
        String path = "/v1/resources/" + encode(id, MAX_PATH_SEGMENT_BYTES, "resource ID");
        if (snapshotSeq != null) {
            if (snapshotSeq.longValue() < 0L) {
                throw invalid("snapshot sequence must not be negative");
            }
            path += "?snapshot_seq=" + snapshotSeq;
        }
        return fixed("GET", path, false, BodyPolicy.FORBIDDEN);
    }

    public static Endpoint deleteResource(String id) throws ClientException {
        return fixed("DELETE", "/v1/resources/" + encode(id, MAX_PATH_SEGMENT_BYTES, "resource ID"), true, BodyPolicy.REQUIRED);
    }

    public static Endpoint searchResources() {
        return fixed("POST", "/v1/resources/search", false, BodyPolicy.REQUIRED);
    }

    public static Endpoint reapRetainedArtifacts() {
        return fixed("POST", "/v1/resources/maintenance/reap-retained", false, BodyPolicy.REQUIRED);
    }

    public static Endpoint getDeletionRecord(String id) throws ClientException {
        return fixed("GET", "/v1/resources/deletions/" + encode(id, MAX_PATH_SEGMENT_BYTES, "deletion ID"), false, BodyPolicy.FORBIDDEN);
    }

    public static Endpoint establishDeletionHold(String id) throws ClientException {
        return approval("/v1/resources/deletions/" + encode(id, MAX_PATH_SEGMENT_BYTES, "deletion ID") + "/hold/establish");
    }

    public static Endpoint releaseDeletionHold(String id) throws ClientException {
        return approval("/v1/resources/deletions/" + encode(id, MAX_PATH_SEGMENT_BYTES, "deletion ID") + "/hold/release");
    }

    public static Endpoint upsertMemory() {
        return fixed("POST", "/v1/memories", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint searchMemories() {
        return fixed("POST", "/v1/memories/search", false, BodyPolicy.REQUIRED);
    }

    public static Endpoint reapExpiredMemories() {
        return fixed("POST", "/v1/memories/maintenance/reap-expired", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint listMemories(String agentId) throws ClientException {
        if (agentId == null || agentId.isEmpty()) {
            return fixed("GET", "/v1/memories", false, BodyPolicy.FORBIDDEN);
        }
        return fixed("GET", "/v1/memories?agent_id=" + encode(agentId, MAX_QUERY_VALUE_BYTES, "agent ID"), false, BodyPolicy.FORBIDDEN);
    }

    public static Endpoint deleteMemory(String id) throws ClientException {
        return fixed("DELETE", "/v1/memories/" + encode(id, MAX_PATH_SEGMENT_BYTES, "memory ID"), true, BodyPolicy.REQUIRED);
    }

    public static Endpoint recordMemoryFeedback() {
        return fixed("POST", "/v1/memory-feedback", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint recordReviewedMemoryFeedback() {
        return fixed("POST", "/v1/memory-feedback/reviewed", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint searchMemoryFeedback() {
        return fixed("POST", "/v1/memory-feedback/search", false, BodyPolicy.REQUIRED);
    }

    public static Endpoint getMemoryFeedback(String id) throws ClientException {
        return fixed("GET", "/v1/memory-feedback/" + encode(id, MAX_PATH_SEGMENT_BYTES, "memory feedback ID"),
                false, BodyPolicy.FORBIDDEN);
    }

    public static Endpoint adjudicateMemoryFeedback(String id) throws ClientException {
        return fixed("POST", "/v1/memory-feedback/" + encode(id, MAX_PATH_SEGMENT_BYTES, "memory feedback ID")
                + "/adjudications", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint getMemoryFeedbackAdjudication(String id) throws ClientException {
        return fixed("GET", "/v1/memory-feedback/" + encode(id, MAX_PATH_SEGMENT_BYTES, "memory feedback ID")
                + "/adjudication", false, BodyPolicy.FORBIDDEN);
    }

    public static Endpoint searchMemoryFeedbackAdjudications(String id) throws ClientException {
        return fixed("POST", "/v1/memory-feedback/" + encode(id, MAX_PATH_SEGMENT_BYTES, "memory feedback ID")
                + "/adjudications/search", false, BodyPolicy.REQUIRED);
    }

    public static Endpoint consolidateMemory() {
        return fixed("POST", "/v1/memory-consolidations", true, BodyPolicy.REQUIRED);
    }

    public static Endpoint getMemoryConsolidation(String id) throws ClientException {
        return fixed("GET", "/v1/memory-consolidations/"
                + encode(id, MAX_PATH_SEGMENT_BYTES, "memory consolidation ID"),
                false, BodyPolicy.FORBIDDEN);
    }

    public static Endpoint outbox(String consumer, Long afterSeq, Integer limit) throws ClientException {
        List<String> query = new ArrayList<String>();
        if (consumer != null && !consumer.isEmpty()) {
            query.add("consumer=" + encode(consumer, MAX_QUERY_VALUE_BYTES, "consumer"));
        }
        if (afterSeq != null) {
            if (afterSeq.longValue() < 0L) {
                throw invalid("after sequence must not be negative");
            }
            query.add("after_seq=" + afterSeq);
        }
        if (limit != null) {
            if (limit.intValue() < 1 || limit.intValue() > 10000) {
                throw invalid("outbox limit must be within 1..=10000");
            }
            query.add("limit=" + limit);
        }
        StringBuilder path = new StringBuilder("/v1/events/outbox");
        for (int index = 0; index < query.size(); index++) {
            path.append(index == 0 ? '?' : '&').append(query.get(index));
        }
        return fixed("GET", path.toString(), false, BodyPolicy.FORBIDDEN);
    }

    public static Endpoint ackOutbox() {
        return fixed("POST", "/v1/events/outbox/ack", true, BodyPolicy.REQUIRED);
    }

    String method() {
        return method;
    }

    String pathAndQuery() {
        return pathAndQuery;
    }

    boolean requiresIdempotency() {
        return requiresIdempotency;
    }

    boolean requiresApproval() {
        return requiresApproval;
    }

    BodyPolicy bodyPolicy() {
        return bodyPolicy;
    }

    private static Endpoint fixed(String method, String path, boolean idempotency, BodyPolicy policy) {
        return new Endpoint(method, path, idempotency, false, policy);
    }

    private static Endpoint approval(String path) {
        return new Endpoint("POST", path, false, true, BodyPolicy.REQUIRED);
    }

    static String encode(String value, int maximum, String name) throws ClientException {
        if (value == null || value.isEmpty()) {
            throw invalid(name + " is required");
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        if (bytes.length > maximum) {
            throw invalid(name + " exceeds " + maximum + " bytes");
        }
        for (byte signed : bytes) {
            int current = signed & 0xff;
            if (current < 0x20 || current == 0x7f) {
                throw invalid(name + " must not contain control characters");
            }
        }
        ByteArrayOutputStream output = new ByteArrayOutputStream(bytes.length);
        char[] hexadecimal = "0123456789ABCDEF".toCharArray();
        for (byte signed : bytes) {
            int current = signed & 0xff;
            if (isUnreserved(current) || current == ':') {
                output.write(current);
            } else {
                output.write('%');
                output.write(hexadecimal[current >>> 4]);
                output.write(hexadecimal[current & 0x0f]);
            }
        }
        return new String(output.toByteArray(), StandardCharsets.US_ASCII);
    }

    private static boolean isUnreserved(int value) {
        return value >= 'a' && value <= 'z'
                || value >= 'A' && value <= 'Z'
                || value >= '0' && value <= '9'
                || value == '-' || value == '.' || value == '_' || value == '~';
    }

    private static ClientException invalid(String message) {
        return new ClientException(ClientException.Kind.INVALID_REQUEST, message);
    }
}
