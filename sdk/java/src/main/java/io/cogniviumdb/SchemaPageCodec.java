package io.cogniviumdb;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

final class SchemaPageCodec {
    static final int MAXIMUM_ROWS = 64;
    static final int MAXIMUM_CONTINUATION_BYTES = 4096;
    static final int MAXIMUM_OUTPUT_BYTES = 16 * 1024 * 1024;
    private static final BigInteger U64_MAX = new BigInteger("18446744073709551615");

    private SchemaPageCodec() {}

    static SchemaPageRequest validated(SchemaPageRequest request) throws ClientException {
        if (request == null) { throw invalid(); }
        String continuation = request.continuation();
        if (request.limit() < 1 || request.limit() > MAXIMUM_ROWS
                || request.maximumOutputBytes() < 2048
                || request.maximumOutputBytes() > MAXIMUM_OUTPUT_BYTES
                || request.deadlineMillis() < 1 || request.deadlineMillis() > 30000
                || continuation != null && !validContinuation(continuation)) {
            throw invalid();
        }
        return request;
    }

    static Endpoint endpoint(SchemaCatalogKind kind, SchemaPageRequest request)
            throws ClientException {
        if (kind == null) { throw invalid(); }
        SchemaPageRequest value = validated(request);
        String path = kind.path() + "?limit=" + value.limit()
                + "&maximum_output_bytes=" + value.maximumOutputBytes()
                + "&deadline_ms=" + value.deadlineMillis();
        if (value.continuation() != null) {
            path += "&continuation=" + value.continuation();
        }
        return Endpoint.schemaPageRead(path, value.maximumOutputBytes());
    }

    static SchemaCatalogPage parse(byte[] body, SchemaCatalogKind kind,
            SchemaPageRequest request) throws ClientException {
        SchemaPageRequest value = validated(request);
        Map<String, Object> envelope = JsonObjectParser.parseGeneralExact(body,
                value.maximumOutputBytes(), value.maximumOutputBytes(), 128);
        if (envelope.size() != 4 || !envelope.containsKey("rows")
                || !envelope.containsKey("revision") || !envelope.containsKey("examined")
                || !envelope.containsKey("continuation")) {
            throw protocol();
        }
        BigInteger revision = unsigned(envelope.get("revision"));
        int examined = boundedInt(envelope.get("examined"), value.limit());
        Object rawRows = envelope.get("rows");
        if (!(rawRows instanceof List<?>)) { throw protocol(); }
        List<?> entries = (List<?>) rawRows;
        if (entries.size() > value.limit()) { throw protocol(); }
        String continuation = null;
        Object rawContinuation = envelope.get("continuation");
        if (rawContinuation != null) {
            if (!(rawContinuation instanceof String)
                    || !validContinuation((String) rawContinuation)) { throw protocol(); }
            continuation = (String) rawContinuation;
        }
        ArrayList<Map<String, Object>> rows = new ArrayList<Map<String, Object>>(entries.size());
        String previousId = null;
        BigInteger previousGeneration = BigInteger.ZERO;
        for (Object raw : entries) {
            if (!(raw instanceof Map<?, ?>)) { throw protocol(); }
            @SuppressWarnings("unchecked")
            Map<String, Object> row = (Map<String, Object>) raw;
            Object rawId = row.get(kind.identityField());
            if (!(rawId instanceof String)) { throw protocol(); }
            String id = (String) rawId;
            if (id.isEmpty() || utf8Length(id) > 1024) { throw protocol(); }
            BigInteger generation = kind.hasGeneration()
                    ? positive(row.get("generation")) : BigInteger.ZERO;
            int identityOrder = previousId == null ? 1 : compareUtf8(id, previousId);
            if (previousId != null && (identityOrder < 0
                    || identityOrder == 0 && generation.compareTo(previousGeneration) <= 0)) {
                throw protocol();
            }
            previousId = id;
            previousGeneration = generation;
            rows.add(row);
        }
        if (examined < rows.size() || examined > rows.size() + 1
                || rows.isEmpty() && (examined != 0 || continuation != null)
                || continuation != null && revision.signum() == 0) {
            throw protocol();
        }
        return new SchemaCatalogPage(rows, revision, examined, continuation);
    }

    private static BigInteger positive(Object value) throws ClientException {
        BigInteger number = unsigned(value);
        if (number.signum() == 0) { throw protocol(); }
        return number;
    }

    private static BigInteger unsigned(Object value) throws ClientException {
        if (!(value instanceof BigInteger)) { throw protocol(); }
        BigInteger number = (BigInteger) value;
        if (number.signum() < 0 || number.compareTo(U64_MAX) > 0) { throw protocol(); }
        return number;
    }

    private static int boundedInt(Object value, int maximum) throws ClientException {
        BigInteger number = unsigned(value);
        if (number.compareTo(BigInteger.valueOf(maximum)) > 0) { throw protocol(); }
        return number.intValue();
    }

    private static boolean validContinuation(String value) {
        int length = utf8Length(value);
        return length >= 1 && length <= MAXIMUM_CONTINUATION_BYTES
                && value.matches("[A-Za-z0-9_-]+");
    }

    private static int utf8Length(String value) {
        try { return RawJsonObject.utf8(value, MAXIMUM_OUTPUT_BYTES).length; }
        catch (ClientException error) { return Integer.MAX_VALUE; }
    }

    private static int compareUtf8(String left, String right) throws ClientException {
        byte[] first = RawJsonObject.utf8(left, MAXIMUM_OUTPUT_BYTES);
        byte[] second = RawJsonObject.utf8(right, MAXIMUM_OUTPUT_BYTES);
        int length = Math.min(first.length, second.length);
        for (int index = 0; index < length; index++) {
            int difference = (first[index] & 0xff) - (second[index] & 0xff);
            if (difference != 0) { return difference; }
        }
        return first.length - second.length;
    }

    private static ClientException invalid() {
        return new ClientException(ClientException.Kind.INVALID_REQUEST,
                "schema page request exceeds its cursor, row, byte or deadline bound");
    }

    private static ClientException protocol() {
        return new ClientException(ClientException.Kind.PROTOCOL,
                "schema page violates its response contract");
    }
}
