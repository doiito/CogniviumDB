package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Fixed, closed logical-read DTOs; no MAC authentication or automatic pagination. */
final class RetentionCodec {
    static final BigInteger U64_MAX = JsonObjectParser.U64_MAX;
    private static final String[] NONE = new String[0];
    private RetentionCodec() {}

    static ClientException protocol() {
        return new ClientException(ClientException.Kind.PROTOCOL, "invalid retention logical DTO");
    }
    private static ClientException invalid() {
        return new ClientException(ClientException.Kind.INVALID_REQUEST, "invalid retention request");
    }
    private static void bound(int value, int low, int high) throws ClientException {
        if (value < low || value > high) { throw invalid(); }
    }
    static BigInteger generation(String value) throws ClientException {
        if (value == null || !value.matches("[1-9][0-9]{0,19}")) { throw invalid(); }
        return generation(new BigInteger(value));
    }
    static BigInteger generation(BigInteger value) throws ClientException {
        if (value == null || value.signum() <= 0 || value.compareTo(U64_MAX) > 0) { throw invalid(); }
        return value;
    }
    static Endpoint generationsEndpoint(RetentionGenerationsRequest request) throws ClientException {
        if (request == null) { request = RetentionGenerationsRequest.defaults(); }
        bound(request.limit(), 1, 256);
        bound(request.maximumExamined(), 1, 4096);
        bound(request.maximumOutputBytes(), 2048, 131072);
        bound(request.deadlineMillis(), 1, 30000);
        previous(request);
        String query = "limit=" + request.limit() + "&maximum_examined=" + request.maximumExamined()
                + "&maximum_output_bytes=" + request.maximumOutputBytes() + "&deadline_ms=" + request.deadlineMillis();
        if (request.state() != null) { query += "&state=" + request.state().wireValue(); }
        if (request.continuation() != null) {
            query += "&continuation=" + Endpoint.encode(request.continuation(), 512, "continuation");
        }
        return endpoint("/v1/retention/generations", query, request.maximumOutputBytes());
    }
    static Endpoint healthEndpoint(RetentionReadRequest request) throws ClientException {
        if (request == null) { request = RetentionReadRequest.defaults(); }
        bound(request.deadlineMillis(), 1, 30000);
        return endpoint("/v1/retention/health", "deadline_ms=" + request.deadlineMillis(), 2048);
    }
    static Endpoint generationEndpoint(BigInteger generation, RetentionReadRequest request) throws ClientException {
        generation(generation);
        if (request == null) { request = RetentionReadRequest.defaults(); }
        bound(request.deadlineMillis(), 1, 30000);
        return endpoint("/v1/retention/generations/" + generation, "deadline_ms=" + request.deadlineMillis(), 2048);
    }
    private static Endpoint endpoint(String path, String query, int cap) throws ClientException {
        if (query.length() > 4096) { throw invalid(); }
        return Endpoint.retentionRead(path + "?" + query, cap);
    }

    private static Map<String, Object> object(Object value, String[] integers, String[] nullable,
            String[] booleans, String[] other) throws ClientException {
        if (!(value instanceof Map)) { throw protocol(); }
        @SuppressWarnings("unchecked")
        Map<String, Object> item = (Map<String, Object>) value;
        if (item.size() != integers.length + nullable.length + booleans.length + other.length) { throw protocol(); }
        for (String[] names : new String[][] {integers, nullable, booleans, other}) {
            for (String name : names) {
                if (!item.containsKey(name)) { throw protocol(); }
            }
        }
        for (String name : integers) {
            if (!(item.get(name) instanceof BigInteger)) { throw protocol(); }
        }
        for (String name : nullable) {
            if (item.get(name) != null && !(item.get(name) instanceof BigInteger)) { throw protocol(); }
        }
        for (String name : booleans) {
            if (!(item.get(name) instanceof Boolean)) { throw protocol(); }
        }
        return item;
    }
    private static BigInteger number(Map<String, Object> item, String name) {
        return (BigInteger) item.get(name);
    }
    static RetentionGenerationMetadata metadata(Object value) throws ClientException {
        Map<String, Object> item = object(value,
                new String[] {"generation", "target_seq", "base_seq", "delta_seq"},
                new String[] {"artifact_bytes", "activated_at", "retired_at", "reclaimed_at"},
                new String[] {"has_failure"}, new String[] {"state"});
        if (number(item, "generation").signum() == 0) { throw protocol(); }
        return new RetentionGenerationMetadata(item, RetentionLifecycleState.parse(item.get("state")));
    }
    static RetentionHealthResponse health(Object value) throws ClientException {
        Map<String, Object> item = object(value,
                new String[] {"catalog_revision", "total_generations", "building", "ready", "active", "retired",
                        "reclaimed", "failed", "provider_config_bytes", "referenced_artifact_bytes"},
                new String[] {"catalog_active_generation", "runtime_generation", "runtime_durable_head"},
                new String[] {"runtime_has_error"}, new String[] {"runtime_phase"});
        return new RetentionHealthResponse(item, RetentionRuntimePhase.parse(item.get("runtime_phase")));
    }
    private static Map<String, Object> token(Object value) throws ClientException {
        Map<String, Object> item = object(value,
                new String[] {"version", "revision", "after_generation"}, NONE, NONE,
                new String[] {"state", "catalog_epoch", "authentication"});
        if (!BigInteger.ONE.equals(item.get("version")) || number(item, "after_generation").signum() == 0) { throw protocol(); }
        if (item.get("state") != null) { RetentionLifecycleState.parse(item.get("state")); }
        byteArray(item.get("catalog_epoch"), 16);
        byteArray(item.get("authentication"), 32);
        if (encodeToken(item).getBytes(StandardCharsets.UTF_8).length > 512) { throw protocol(); }
        return item;
    }
    private static void byteArray(Object value, int length) throws ClientException {
        if (!(value instanceof List) || ((List<?>) value).size() != length) { throw protocol(); }
        for (Object element : (List<?>) value) {
            if (!(element instanceof BigInteger) || ((BigInteger) element).compareTo(BigInteger.valueOf(255)) > 0) {
                throw protocol();
            }
        }
    }
    private static boolean filter(Object value, RetentionLifecycleState expected) {
        return expected == null ? value == null : expected.wireValue().equals(value);
    }
    private static Map<String, Object> previous(RetentionGenerationsRequest request) throws ClientException {
        if (request.continuation() == null) { return null; }
        // Reject large caller strings before allocating the UTF-8 byte array.
        if (request.continuation().isEmpty() || request.continuation().length() > 512) { throw invalid(); }
        byte[] bytes = request.continuation().getBytes(StandardCharsets.UTF_8);
        if (bytes.length == 0 || bytes.length > 512) { throw invalid(); }
        try {
            Map<String, Object> item = token(JsonObjectParser.parseExact(bytes));
            if (!filter(item.get("state"), request.state())) { throw invalid(); }
            return item;
        } catch (ClientException error) {
            throw invalid();
        }
    }
    static RetentionGenerationsResponse page(Object value, RetentionGenerationsRequest request) throws ClientException {
        Map<String, Object> item = object(value, new String[] {"revision", "examined"}, NONE, NONE,
                new String[] {"rows", "continuation"});
        if (!(item.get("rows") instanceof List)) { throw protocol(); }
        List<?> rawRows = (List<?>) item.get("rows");
        BigInteger examined = number(item, "examined");
        if (rawRows.size() > request.limit() || examined.compareTo(BigInteger.valueOf(rawRows.size())) < 0
                || examined.compareTo(BigInteger.valueOf(request.maximumExamined())) > 0) { throw protocol(); }
        Map<String, Object> old = previous(request);
        BigInteger start = old == null ? BigInteger.ZERO : number(old, "after_generation");
        if (old != null && !old.get("revision").equals(item.get("revision"))) { throw protocol(); }
        BigInteger after = start;
        List<RetentionGenerationMetadata> rows = new ArrayList<RetentionGenerationMetadata>(rawRows.size());
        for (Object raw : rawRows) {
            RetentionGenerationMetadata row = metadata(raw);
            if (row.generation().compareTo(after) <= 0 || (request.state() != null && request.state() != row.state())) { throw protocol(); }
            after = row.generation();
            rows.add(row);
        }
        String continuation = null;
        if (item.get("continuation") != null) {
            Map<String, Object> next = token(item.get("continuation"));
            if (examined.signum() == 0 || !next.get("revision").equals(item.get("revision"))
                    || !filter(next.get("state"), request.state())
                    || number(next, "after_generation").compareTo(after) < 0
                    || number(next, "after_generation").compareTo(start) <= 0
                    || (old != null && !old.get("catalog_epoch").equals(next.get("catalog_epoch")))) { throw protocol(); }
            continuation = encodeToken(next);
        }
        return new RetentionGenerationsResponse(rows, number(item, "revision"), examined.intValue(), continuation);
    }
    private static String arrayJson(Object value) {
        StringBuilder output = new StringBuilder("[");
        for (Object element : (List<?>) value) {
            if (output.length() > 1) { output.append(','); }
            output.append(element);
        }
        return output.append(']').toString();
    }
    private static String encodeToken(Map<String, Object> item) {
        String state = item.get("state") == null ? "null" : "\"" + item.get("state") + "\"";
        return "{\"version\":" + item.get("version") + ",\"catalog_epoch\":" + arrayJson(item.get("catalog_epoch"))
                + ",\"revision\":" + item.get("revision") + ",\"after_generation\":" + item.get("after_generation")
                + ",\"state\":" + state + ",\"authentication\":" + arrayJson(item.get("authentication")) + "}";
    }
}
