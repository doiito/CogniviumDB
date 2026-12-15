package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Exact wire boundaries and closed Query audit envelopes. */
final class QueryAuditCodec {
    private static final BigInteger U64_MAX = JsonObjectParser.U64_MAX;
    private static final BigInteger I64_MIN = new BigInteger("-9223372036854775808");
    private static final BigInteger I64_MAX = new BigInteger("9223372036854775807");
    private static final BigInteger U32_MAX = new BigInteger("4294967295");
    private static final BigInteger BYTE_MAX = BigInteger.valueOf(255);
    private QueryAuditCodec() {}

    private static ClientException invalid() {
        return new ClientException(ClientException.Kind.INVALID_REQUEST, "invalid Query audit request");
    }
    private static ClientException protocol() {
        return new ClientException(ClientException.Kind.PROTOCOL, "invalid Query audit response");
    }
    private static void requestBound(int value, int low, int high) throws ClientException {
        if (value < low || value > high) { throw invalid(); }
    }
    private static BigInteger requestSeq(BigInteger value) throws ClientException {
        if (value == null || value.signum() < 0 || value.compareTo(U64_MAX) > 0) { throw invalid(); }
        return value;
    }
    static QueryAuditReadRequest validated(QueryAuditReadRequest request) throws ClientException {
        if (request == null) { request = QueryAuditReadRequest.defaults(); }
        BigInteger after = requestSeq(request.afterSeq());
        if (request.throughSeq() != null && requestSeq(request.throughSeq()).compareTo(after) < 0) { throw invalid(); }
        requestBound(request.maxRows(), 1, 256);
        requestBound(request.maxMaterializedBytes(), 1, 16 * 1024 * 1024);
        requestBound(request.deadlineMillis(), 1, 30000);
        return request;
    }
    static void expectedTenant(String value) throws ClientException {
        if (value == null || value.isEmpty()) { throw invalid(); }
    }
    static Endpoint endpoint(QueryAuditReadRequest request) throws ClientException {
        QueryAuditReadRequest valid = validated(request);
        String query = "after_seq=" + valid.afterSeq() + "&max_rows=" + valid.maxRows()
                + "&max_materialized_bytes=" + valid.maxMaterializedBytes()
                + "&deadline_ms=" + valid.deadlineMillis();
        if (valid.throughSeq() != null) { query += "&through_seq=" + valid.throughSeq(); }
        return Endpoint.queryAuditRead("/v1/audit/query-pages?" + query);
    }
    private static Map<String, Object> closed(Object value, String[] required, String[] optional) throws ClientException {
        if (!(value instanceof Map)) { throw protocol(); }
        @SuppressWarnings("unchecked")
        Map<String, Object> item = (Map<String, Object>) value;
        if (item.size() < required.length || item.size() > required.length + optional.length) { throw protocol(); }
        for (String name : required) { if (!item.containsKey(name)) { throw protocol(); } }
        for (String name : item.keySet()) {
            boolean accepted = false;
            for (String field : required) { if (field.equals(name)) { accepted = true; break; } }
            for (String field : optional) { if (field.equals(name)) { accepted = true; break; } }
            if (!accepted) { throw protocol(); }
        }
        return item;
    }
    private static Map<String, Object> closed(Object value, String... required) throws ClientException {
        return closed(value, required, new String[0]);
    }
    private static BigInteger uint(Object value) throws ClientException {
        if (!(value instanceof BigInteger)) { throw protocol(); }
        BigInteger number = (BigInteger) value;
        if (number.signum() < 0 || number.compareTo(U64_MAX) > 0) { throw protocol(); }
        return number;
    }
    private static BigInteger signed(Object value) throws ClientException {
        if (!(value instanceof BigInteger)) { throw protocol(); }
        BigInteger number = (BigInteger) value;
        if (number.compareTo(I64_MIN) < 0 || number.compareTo(I64_MAX) > 0) { throw protocol(); }
        return number;
    }
    private static long u32(Object value) throws ClientException {
        BigInteger number = uint(value);
        if (number.compareTo(U32_MAX) > 0) { throw protocol(); }
        return number.longValue();
    }
    private static String text(Object value) throws ClientException {
        if (!(value instanceof String)) { throw protocol(); }
        return (String) value;
    }
    private static List<Integer> digest(Object value) throws ClientException {
        if (!(value instanceof List) || ((List<?>) value).size() != 32) { throw protocol(); }
        ArrayList<Integer> bytes = new ArrayList<Integer>(32);
        for (Object element : (List<?>) value) {
            BigInteger byteValue = uint(element);
            if (byteValue.compareTo(BYTE_MAX) > 0) { throw protocol(); }
            bytes.add(Integer.valueOf(byteValue.intValue()));
        }
        return Collections.unmodifiableList(bytes);
    }
    private static QueryAuditReadPage.Event event(Object value) throws ClientException {
        Map<String, Object> item = closed(value,
                new String[] {"id", "tenant_id", "action", "subject", "object_ids", "outcome", "timestamp", "commit_seq"},
                new String[] {"hook"});
        if (item.containsKey("hook") && item.get("hook") != null
                || !(item.get("object_ids") instanceof List) || !((List<?>) item.get("object_ids")).isEmpty()) { throw protocol(); }
        String subject = text(item.get("subject"));
        if (subject.isEmpty() || subject.getBytes(StandardCharsets.UTF_8).length > 512
                || !subject.trim().equals(subject)) { throw protocol(); }
        for (int index = 0; index < subject.length(); index++) {
            char unit = subject.charAt(index);
            if (unit < 32 || unit == 127) { throw protocol(); }
        }
        return new QueryAuditReadPage.Event(text(item.get("id")), text(item.get("tenant_id")),
                text(item.get("action")), subject, text(item.get("outcome")),
                signed(item.get("timestamp")), uint(item.get("commit_seq")));
    }
    private static QueryAuditReadPage.Page page(Object value) throws ClientException {
        Map<String, Object> item = closed(value, "execution_id", "page_ordinal", "identity_digest", "rule_stamp",
                "authorization_digest", "plan_digest", "snapshot_seq", "request_digest", "publication",
                "row_count", "result_digest");
        String execution = text(item.get("execution_id"));
        if (!execution.matches("[0-9a-f]{32}")) { throw protocol(); }
        Map<String, Object> rawStamp = closed(item.get("rule_stamp"), "generation", "digest");
        QueryAuditReadPage.RuleStamp stamp = new QueryAuditReadPage.RuleStamp(
                uint(rawStamp.get("generation")), digest(rawStamp.get("digest")));
        String publication = text(item.get("publication"));
        if (!"atomic".equals(publication) && !"materialized_page".equals(publication)
                && !"streaming_page".equals(publication)) { throw protocol(); }
        return new QueryAuditReadPage.Page(execution, u32(item.get("page_ordinal")),
                digest(item.get("identity_digest")), stamp, digest(item.get("authorization_digest")),
                digest(item.get("plan_digest")), uint(item.get("snapshot_seq")),
                digest(item.get("request_digest")), publication, u32(item.get("row_count")),
                digest(item.get("result_digest")));
    }
    static QueryAuditReadPage parse(byte[] body, int maximumBytes, QueryAuditReadRequest request,
            String expectedTenant) throws ClientException {
        Map<String, Object> item = closed(JsonObjectParser.parseExact(body, maximumBytes, 131072, true),
                "through_seq", "entries", "next_after_seq");
        BigInteger head = uint(item.get("through_seq"));
        BigInteger cursor = item.get("next_after_seq") == null ? null : uint(item.get("next_after_seq"));
        if (!(item.get("entries") instanceof List)) { throw protocol(); }
        List<?> rawEntries = (List<?>) item.get("entries");
        if (rawEntries.size() > request.maxRows() || head.compareTo(request.afterSeq()) < 0
                || request.throughSeq() != null && !head.equals(request.throughSeq())
                || cursor != null && rawEntries.isEmpty()) { throw protocol(); }
        BigInteger previous = request.afterSeq();
        Set<String> identities = new HashSet<String>();
        List<QueryAuditReadPage.Entry> entries = new ArrayList<QueryAuditReadPage.Entry>(rawEntries.size());
        for (Object raw : rawEntries) {
            Map<String, Object> pair = closed(raw, "audit", "page");
            QueryAuditReadPage.Event audit = event(pair.get("audit"));
            QueryAuditReadPage.Page proof = page(pair.get("page"));
            String identity = proof.executionId() + ":" + proof.pageOrdinal();
            if (audit.commitSeq().compareTo(previous) <= 0 || audit.commitSeq().compareTo(head) > 0
                    || !expectedTenant.equals(audit.tenantId()) || !"query_page_prepared".equals(audit.action())
                    || !"committed".equals(audit.outcome()) || !audit.id().equals("query-audit:" + identity)
                    || proof.snapshotSeq().compareTo(audit.commitSeq()) >= 0 || proof.rowCount() > 10000
                    || "atomic".equals(proof.publication()) && proof.pageOrdinal() != 0
                    || !identities.add(identity)) { throw protocol(); }
            previous = audit.commitSeq();
            entries.add(new QueryAuditReadPage.Entry(audit, proof));
        }
        if (cursor != null && !cursor.equals(previous)) { throw protocol(); }
        return new QueryAuditReadPage(head, entries, cursor);
    }
}
