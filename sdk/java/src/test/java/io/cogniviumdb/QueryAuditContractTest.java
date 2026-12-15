package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Exact Query audit page and local-preflight checks without network access. */
public final class QueryAuditContractTest {
    private static final String ID = "0123456789abcdef0123456789abcdef";
    private static final BigInteger MAX = JsonObjectParser.U64_MAX;
    private static final String DIGEST = digest();
    private QueryAuditContractTest() {}

    private interface Action { void run() throws Exception; }
    private static void equal(Object expected, Object actual) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError("expected " + expected + ", got " + actual);
        }
    }
    private static void rejects(ClientException.Kind kind, Action action) throws Exception {
        try { action.run(); } catch (ClientException error) { equal(kind, error.getKind()); return; }
        throw new AssertionError("expected " + kind);
    }
    private static String digest() {
        StringBuilder out = new StringBuilder("[");
        for (int index = 0; index < 32; index++) { if (index > 0) { out.append(','); } out.append('7'); }
        return out.append(']').toString();
    }
    private static String entry(long sequence, int ordinal) {
        return "{\"audit\":{\"id\":\"query-audit:" + ID + ":" + ordinal
                + "\",\"tenant_id\":\"tenant-a\",\"action\":\"query_page_prepared\","
                + "\"subject\":\"auditor-a\",\"object_ids\":[],\"outcome\":\"committed\","
                + "\"timestamp\":-9223372036854775808,\"commit_seq\":" + sequence + "},"
                + "\"page\":{\"execution_id\":\"" + ID + "\",\"page_ordinal\":" + ordinal
                + ",\"identity_digest\":" + DIGEST + ",\"rule_stamp\":{\"generation\":1,\"digest\":" + DIGEST
                + "},\"authorization_digest\":" + DIGEST + ",\"plan_digest\":" + DIGEST
                + ",\"snapshot_seq\":1,\"request_digest\":" + DIGEST
                + ",\"publication\":\"materialized_page\",\"row_count\":2,\"result_digest\":" + DIGEST + "}}";
    }
    private static String first() {
        return "{\"through_seq\":" + MAX + ",\"entries\":[" + entry(10, 0) + "],\"next_after_seq\":10}";
    }
    private static String terminal() {
        return "{\"through_seq\":" + MAX + ",\"entries\":[],\"next_after_seq\":null}";
    }
    private static final class Fake implements HttpTransport {
        private final ArrayDeque<String> replies = new ArrayDeque<String>();
        private int calls;
        private TransportRequest last;
        Fake(String... bodies) { Collections.addAll(replies, bodies); }
        @Override public TransportResponse exchange(TransportRequest request) throws ClientException {
            calls++; last = request;
            String body = replies.remove();
            Map<String, String> headers = new LinkedHashMap<String, String>();
            headers.put("Content-Type", "application/json");
            headers.put(CogniviumClient.PROTOCOL_VERSION_HEADER, "1");
            return new TransportResponse(200, headers, body.getBytes(StandardCharsets.UTF_8));
        }
        @Override public void close() {}
    }
    private static CogniviumClient client(Fake transport, int cap) throws ClientException {
        return new CogniviumClient(ClientConfig.builder("http://127.0.0.1:8080", "secret-token")
                .allowInsecureLoopback(true).maxResponseBytes(cap).build(), transport);
    }
    public static void main(String[] arguments) throws Exception {
        QueryAuditReadRequest request = QueryAuditReadRequest.defaults().withMaxRows(1);
        Fake wire = new Fake(first(), terminal());
        try (CogniviumClient sdk = client(wire, 16 * 1024 * 1024)) {
            QueryAuditReadPage page = sdk.queryAuditHistory(request, "tenant-a");
            equal(MAX, page.throughSeq());
            equal(new BigInteger("-9223372036854775808"), page.entries().get(0).audit().timestamp());
            equal(BigInteger.ONE, page.entries().get(0).page().ruleStamp().generation());
            equal(Integer.valueOf(32), Integer.valueOf(page.entries().get(0).page().identityDigest().size()));
            equal("GET", wire.last.method()); equal(null, wire.last.body());
            equal(null, wire.last.headers().get("Idempotency-Key"));
            equal("/v1/audit/query-pages?after_seq=0&max_rows=1&max_materialized_bytes=65536&deadline_ms=30000",
                    wire.last.pathAndQuery());
            rejects(ClientException.Kind.INVALID_REQUEST,
                    () -> sdk.queryAuditHistory(request, "tenant-a", RequestOptions.idempotent("write-key")));
            rejects(ClientException.Kind.INVALID_REQUEST,
                    () -> sdk.queryAuditHistory(request.withAfterSeq(MAX.add(BigInteger.ONE)), "tenant-a"));
            rejects(ClientException.Kind.INVALID_REQUEST,
                    () -> sdk.queryAuditHistory(request.withAfterSeq(null), "tenant-a"));
            rejects(ClientException.Kind.INVALID_REQUEST,
                    () -> sdk.queryAuditHistory(request.withMaxRows(0), "tenant-a"));
            rejects(ClientException.Kind.INVALID_REQUEST,
                    () -> sdk.queryAuditHistory(request.withMaxRows(257), "tenant-a"));
            rejects(ClientException.Kind.INVALID_REQUEST,
                    () -> sdk.queryAuditHistory(request.withMaxMaterializedBytes(0), "tenant-a"));
            rejects(ClientException.Kind.INVALID_REQUEST,
                    () -> sdk.queryAuditHistory(request.withDeadlineMillis(30001), "tenant-a"));
            rejects(ClientException.Kind.INVALID_REQUEST,
                    () -> sdk.queryAuditHistory(request.withThroughSeq(BigInteger.ZERO).withAfterSeq(BigInteger.ONE), "tenant-a"));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> sdk.queryAuditHistory(request, ""));
            equal(Integer.valueOf(1), Integer.valueOf(wire.calls));
            QueryAuditReadPage end = sdk.queryAuditHistory(request.withThroughSeq(MAX).withAfterSeq(BigInteger.TEN), "tenant-a");
            equal(Integer.valueOf(0), Integer.valueOf(end.entries().size())); equal(null, end.nextAfterSeq());
            equal(MAX.toString(), wire.last.pathAndQuery().substring(wire.last.pathAndQuery().indexOf("through_seq=") + 12));
            try { page.entries().clear(); throw new AssertionError("mutable rows"); }
            catch (UnsupportedOperationException expected) { /* immutable DTO */ }
        }
        for (String body : new String[] {
                first().replace("\"tenant-a\"", "\"tenant-b\""),
                first().replace("\"through_seq\":" + MAX, "\"through_seq\":9"),
                first().replace("\"next_after_seq\":10", "\"next_after_seq\":9"),
                first().replace("\"identity_digest\":" + DIGEST, "\"identity_digest\":[1]"),
                first().replace("\"row_count\":2", "\"row_count\":10001"),
                first().replace("\"snapshot_seq\":1", "\"snapshot_seq\":10"),
                first().replace("\"object_ids\":[]", "\"object_ids\":[\"x\"]"),
                first().replace("\"subject\"", "\"hook\":{},\"subject\""),
                first().replace("\"page_ordinal\":0", "\"page_ordinal\":1"),
                first().replace("\"commit_seq\":10", "\"commit_seq\":0"),
                first().replace("\"entries\":[", "\"private\":1,\"entries\":["),
                first().replace("\"through_seq\":" + MAX, "\"through_seq\":" + MAX + ",\"through_seq\":1"),
                first().replace("\"timestamp\":-9223372036854775808", "\"timestamp\":-9223372036854775809"),
                first().replace("\"timestamp\":-9223372036854775808", "\"timestamp\":9223372036854775808"),
        }) {
            try (CogniviumClient sdk = client(new Fake(body), 16 * 1024 * 1024)) {
                rejects(ClientException.Kind.PROTOCOL, () -> sdk.queryAuditHistory(request, "tenant-a"));
            }
        }
        String duplicate = "{\"through_seq\":" + MAX + ",\"entries\":[" + entry(10, 0)
                + "," + entry(10, 0) + "],\"next_after_seq\":10}";
        try (CogniviumClient sdk = client(new Fake(duplicate), 16 * 1024 * 1024)) {
            rejects(ClientException.Kind.PROTOCOL,
                    () -> sdk.queryAuditHistory(request.withMaxRows(2), "tenant-a"));
        }
        rejects(ClientException.Kind.PROTOCOL, () -> JsonObjectParser.parseExact(
                "{\"n\":-1}".getBytes(StandardCharsets.UTF_8)));
        Fake oversize = new Fake(terminal());
        try (CogniviumClient sdk = client(oversize, 32)) {
            rejects(ClientException.Kind.RESPONSE_TOO_LARGE,
                    () -> sdk.queryAuditHistory(request.withMaxMaterializedBytes(1), "tenant-a"));
        }
        System.out.println("QUERY AUDIT CONTRACT PASS");
    }
}
