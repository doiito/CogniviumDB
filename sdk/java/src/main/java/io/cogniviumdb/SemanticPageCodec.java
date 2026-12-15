package io.cogniviumdb;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class SemanticPageCodec {
    static final int MAXIMUM_ROWS = 64;
    static final int MAXIMUM_EXAMINED = 65536;
    static final int MAXIMUM_CONTINUATION_BYTES = 256;
    static final int MAXIMUM_OUTPUT_BYTES = 16 * 1024 * 1024;
    private static final BigInteger U64_MAX = new BigInteger("18446744073709551615");

    private SemanticPageCodec() {}

    static SemanticDerivedPageRequest validated(SemanticDerivedPageRequest request)
            throws ClientException {
        if (request == null) { throw invalid(); }
        validateCommon(request);
        unsignedSelector(request.snapshotSeq(), false);
        return request;
    }

    static ProjectionRowsPageRequest validated(ProjectionRowsPageRequest request)
            throws ClientException {
        if (request == null) { throw invalid(); }
        validateCommon(request);
        unsignedSelector(request.generation(), true);
        return request;
    }

    static Endpoint derivedEndpoint(String documentId, SemanticDerivedPageRequest request)
            throws ClientException {
        SemanticDerivedPageRequest value = validated(request);
        String path = "/v1/semantic/documents/" + resource(documentId)
                + "/derived/pages?";
        if (value.snapshotSeq() != null) {
            path += "snapshot_seq=" + value.snapshotSeq() + "&";
        }
        return Endpoint.semanticPageRead(path + query(value), value.maximumOutputBytes());
    }

    static Endpoint projectionEndpoint(String projectionSetId, ProjectionRowsPageRequest request)
            throws ClientException {
        ProjectionRowsPageRequest value = validated(request);
        String path = "/v1/projections/" + resource(projectionSetId) + "/rows/pages?";
        if (value.generation() != null) {
            path += "generation=" + value.generation() + "&";
        }
        return Endpoint.semanticPageRead(path + query(value), value.maximumOutputBytes());
    }

    static SemanticDerivedPage parseDerived(byte[] body, String documentId,
            SemanticDerivedPageRequest request) throws ClientException {
        SemanticDerivedPageRequest value = validated(request);
        resource(documentId);
        PageEnvelope envelope = envelope(body, value, false);
        if (value.snapshotSeq() != null && !value.snapshotSeq().equals(envelope.snapshotSeq)) {
            throw protocol();
        }
        for (Map<String, Object> row : envelope.rows) {
            requiredString(row, "tenant_id");
            requiredString(row, "ontology_id");
            if (!documentId.equals(requiredString(row, "semantic_document_id"))
                    || !(row.get("statement") instanceof Map<?, ?>)) { throw protocol(); }
            positive(row.get("semantic_document_version"));
            positive(row.get("ontology_generation"));
            visible(row, envelope.snapshotSeq);
        }
        return new SemanticDerivedPage(envelope.rows, envelope.snapshotSeq,
                envelope.examined, envelope.continuation);
    }

    static ProjectionRowsPage parseProjection(byte[] body, String projectionSetId,
            ProjectionRowsPageRequest request) throws ClientException {
        ProjectionRowsPageRequest value = validated(request);
        resource(projectionSetId);
        PageEnvelope envelope = envelope(body, value, true);
        BigInteger generation = positive(envelope.object.get("generation"));
        if (value.generation() != null && !value.generation().equals(generation)) {
            throw protocol();
        }
        for (Map<String, Object> row : envelope.rows) {
            requiredString(row, "tenant_id");
            requiredString(row, "semantic_document_id");
            if (!projectionSetId.equals(requiredString(row, "projection_set_id"))
                    || !generation.equals(positive(row.get("projection_generation")))
                    || !(row.get("row") instanceof Map<?, ?>)) { throw protocol(); }
            positive(row.get("semantic_document_version"));
            visible(row, envelope.snapshotSeq);
        }
        return new ProjectionRowsPage(envelope.rows, envelope.snapshotSeq, generation,
                envelope.examined, envelope.continuation);
    }

    static List<Map<String, Object>> immutableRows(List<Map<String, Object>> values) {
        ArrayList<Map<String, Object>> rows = new ArrayList<Map<String, Object>>(values.size());
        for (Map<String, Object> row : values) {
            @SuppressWarnings("unchecked")
            Map<String, Object> copy = (Map<String, Object>) immutable(row);
            rows.add(copy);
        }
        return Collections.unmodifiableList(rows);
    }

    private static Object immutable(Object value) {
        if (value instanceof Map<?, ?>) {
            LinkedHashMap<String, Object> copy = new LinkedHashMap<String, Object>();
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                copy.put((String) entry.getKey(), immutable(entry.getValue()));
            }
            return Collections.unmodifiableMap(copy);
        }
        if (value instanceof List<?>) {
            ArrayList<Object> copy = new ArrayList<Object>();
            for (Object entry : (List<?>) value) { copy.add(immutable(entry)); }
            return Collections.unmodifiableList(copy);
        }
        return value;
    }

    private static PageEnvelope envelope(byte[] body, SemanticPageRequestView request,
            boolean projection) throws ClientException {
        Map<String, Object> object = JsonObjectParser.parseGeneralExact(body,
                request.maximumOutputBytes(), request.maximumOutputBytes(), 128);
        int fields = projection ? 5 : 4;
        if (object.size() != fields || !object.containsKey("rows")
                || !object.containsKey("snapshot_seq") || !object.containsKey("examined")
                || !object.containsKey("continuation")
                || projection && !object.containsKey("generation")) { throw protocol(); }
        Object rawRows = object.get("rows");
        if (!(rawRows instanceof List<?>)) { throw protocol(); }
        List<?> entries = (List<?>) rawRows;
        if (entries.size() > request.limit()) { throw protocol(); }
        ArrayList<Map<String, Object>> rows = new ArrayList<Map<String, Object>>(entries.size());
        for (Object raw : entries) {
            if (!(raw instanceof Map<?, ?>)) { throw protocol(); }
            @SuppressWarnings("unchecked")
            Map<String, Object> row = (Map<String, Object>) raw;
            rows.add(row);
        }
        BigInteger snapshot = unsigned(object.get("snapshot_seq"));
        int examined = boundedInt(object.get("examined"), request.maximumExamined());
        String continuation = continuation(object.get("continuation"));
        if (rows.size() > examined || continuation != null && examined == 0) { throw protocol(); }
        return new PageEnvelope(object, rows, snapshot, examined, continuation);
    }

    private static String query(SemanticPageRequestView request) {
        String value = "limit=" + request.limit()
                + "&maximum_examined=" + request.maximumExamined()
                + "&maximum_output_bytes=" + request.maximumOutputBytes()
                + "&deadline_ms=" + request.deadlineMillis();
        return request.continuation() == null
                ? value : value + "&continuation=" + request.continuation();
    }

    private static void validateCommon(SemanticPageRequestView request) throws ClientException {
        String continuation = request.continuation();
        if (request.limit() < 1 || request.limit() > MAXIMUM_ROWS
                || request.maximumExamined() < 1
                || request.maximumExamined() > MAXIMUM_EXAMINED
                || request.maximumOutputBytes() < 2048
                || request.maximumOutputBytes() > MAXIMUM_OUTPUT_BYTES
                || request.deadlineMillis() < 1 || request.deadlineMillis() > 30000
                || continuation != null && !validContinuation(continuation)) { throw invalid(); }
    }

    private static void unsignedSelector(BigInteger value, boolean positive)
            throws ClientException {
        if (value != null && (value.signum() < (positive ? 1 : 0)
                || value.compareTo(U64_MAX) > 0)) { throw invalid(); }
    }

    private static String resource(String value) throws ClientException {
        try {
            byte[] bytes = RawJsonObject.utf8(value, 1024);
            for (byte current : bytes) {
                int code = current & 0xff;
                if (code < 0x20 || code == 0x7f) { throw invalid(); }
            }
        } catch (ClientException error) {
            throw invalid();
        }
        return Endpoint.encode(value, 1024, "semantic page resource");
    }

    private static String continuation(Object raw) throws ClientException {
        if (raw == null) { return null; }
        if (!(raw instanceof String) || !validContinuation((String) raw)) { throw protocol(); }
        return (String) raw;
    }

    private static boolean validContinuation(String value) {
        if (value == null || value.length() < 1 || value.length() > MAXIMUM_CONTINUATION_BYTES) {
            return false;
        }
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (!(current >= 'a' && current <= 'z' || current >= 'A' && current <= 'Z'
                    || current >= '0' && current <= '9' || current == '_' || current == '-')) {
                return false;
            }
        }
        return true;
    }

    private static String requiredString(Map<String, Object> row, String field)
            throws ClientException {
        Object raw = row.get(field);
        if (!(raw instanceof String)) { throw protocol(); }
        String value = (String) raw;
        try { RawJsonObject.utf8(value, 1024); }
        catch (ClientException error) { throw protocol(); }
        return value;
    }

    private static void visible(Map<String, Object> row, BigInteger snapshot)
            throws ClientException {
        BigInteger from = positive(row.get("system_from"));
        if (!row.containsKey("system_to")) { throw protocol(); }
        Object rawTo = row.get("system_to");
        BigInteger to = rawTo == null ? null : unsigned(rawTo);
        if (from.compareTo(snapshot) > 0 || to != null && to.compareTo(snapshot) <= 0) {
            throw protocol();
        }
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

    private static ClientException invalid() {
        return new ClientException(ClientException.Kind.INVALID_REQUEST,
                "semantic page request exceeds its cursor, row, work, byte or deadline bound");
    }

    private static ClientException protocol() {
        return new ClientException(ClientException.Kind.PROTOCOL,
                "semantic page violates its response contract");
    }

    private static final class PageEnvelope {
        private final Map<String, Object> object;
        private final List<Map<String, Object>> rows;
        private final BigInteger snapshotSeq;
        private final int examined;
        private final String continuation;

        PageEnvelope(Map<String, Object> value, List<Map<String, Object>> pageRows,
                BigInteger snapshot, int scanned, String cursor) {
            object = value;
            rows = pageRows;
            snapshotSeq = snapshot;
            examined = scanned;
            continuation = cursor;
        }
    }
}
