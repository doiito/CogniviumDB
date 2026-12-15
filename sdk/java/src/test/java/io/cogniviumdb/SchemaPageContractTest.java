package io.cogniviumdb;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

public final class SchemaPageContractTest {
    private SchemaPageContractTest() {}

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 1) { throw new AssertionError("schema page contract required"); }
        String source = new String(Files.readAllBytes(Paths.get(arguments[0])), StandardCharsets.UTF_8);
        Map<String, Object> contract = JsonObjectParser.parse(source);
        @SuppressWarnings("unchecked")
        Map<String, Object> valid = (Map<String, Object>) contract.get("valid_context");
        SchemaPageRequest request = SchemaPageRequest.defaults()
                .withContinuation((String) valid.get("continuation"))
                .withLimit(Integer.parseInt((String) valid.get("limit")))
                .withMaximumOutputBytes(Integer.parseInt((String) valid.get("maximum_output_bytes")))
                .withDeadlineMillis(Integer.parseInt((String) valid.get("deadline_ms")));
        Endpoint endpoint = Endpoint.schemaPage(SchemaCatalogKind.CONTEXT, request);
        equal(valid.get("path_and_query"), endpoint.pathAndQuery(), "schema page path");
        equal(Integer.valueOf(request.maximumOutputBytes()), Integer.valueOf(endpoint.maxResponseBytes()),
                "schema page response cap");

        Reply reply = new Reply((String) valid.get("body"));
        CogniviumClient client = client(reply);
        SchemaCatalogPage page = client.contextPage(request);
        equal(new BigInteger("18446744073709551615"), page.revision(), "u64 revision");
        @SuppressWarnings("unchecked")
        Map<String, Object> future = (Map<String, Object>) page.rows().get(0).get("future");
        equal(new BigInteger("9007199254740993"), future.get("large"), "large integer");
        equal(new BigDecimal("1.25"), future.get("ratio"), "decimal row");
        equal(Integer.valueOf(request.maximumOutputBytes()), Integer.valueOf(reply.maximum),
                "transport response cap");

        int calls = reply.calls.get();
        SchemaPageRequest[] invalidRequests = new SchemaPageRequest[] {
            SchemaPageRequest.defaults().withLimit(0),
            SchemaPageRequest.defaults().withLimit(65),
            SchemaPageRequest.defaults().withMaximumOutputBytes(2047),
            SchemaPageRequest.defaults().withDeadlineMillis(0),
            SchemaPageRequest.defaults().withContinuation("bad=")
        };
        for (final SchemaPageRequest invalid : invalidRequests) {
            expect(ClientException.Kind.INVALID_REQUEST, new Action() {
                @Override public void run() throws Exception { client.contextPage(invalid); }
            });
        }
        equal(Integer.valueOf(calls), Integer.valueOf(reply.calls.get()), "invalid transport calls");

        @SuppressWarnings("unchecked")
        List<Object> invalidResponses = (List<Object>) contract.get("invalid_responses");
        for (Object raw : invalidResponses) {
            @SuppressWarnings("unchecked")
            Map<String, Object> item = (Map<String, Object>) raw;
            final CogniviumClient invalidClient = client(new Reply((String) item.get("body")));
            expect(ClientException.Kind.PROTOCOL, new Action() {
                @Override public void run() throws Exception {
                    invalidClient.contextPage(SchemaPageRequest.defaults());
                }
            });
        }

        for (SchemaCatalogKind kind : SchemaCatalogKind.values()) {
            String field;
            switch (kind) {
                case CONTEXT: field = "\"content_hash\":\"a\""; break;
                case SHAPE_SET: field = "\"shape_set_id\":\"a\",\"generation\":1"; break;
                case ONTOLOGY: field = "\"ontology_id\":\"a\",\"generation\":1"; break;
                case PROJECTION_SET: field = "\"projection_set_id\":\"a\",\"generation\":1"; break;
                default: throw new AssertionError(kind);
            }
            String body = "{\"rows\":[{" + field
                    + "}],\"revision\":1,\"examined\":1,\"continuation\":null}";
            SchemaPageCodec.parse(body.getBytes(StandardCharsets.UTF_8), kind,
                    SchemaPageRequest.defaults());
        }
        client.close();
    }

    private static CogniviumClient client(Reply reply) throws Exception {
        return new CogniviumClient(ClientConfig.builder("https://db.example", "secret-token")
                .maxResponseBytes(SchemaPageCodec.MAXIMUM_OUTPUT_BYTES).build(), reply);
    }

    private static final class Reply implements HttpTransport {
        private final byte[] body;
        private final AtomicInteger calls = new AtomicInteger();
        private int maximum;
        Reply(String value) { body = value.getBytes(StandardCharsets.UTF_8); }
        @Override public TransportResponse exchange(TransportRequest request) throws ClientException {
            calls.incrementAndGet(); maximum = request.maxResponseBytes();
            Map<String, String> headers = new LinkedHashMap<String, String>();
            headers.put(CogniviumClient.PROTOCOL_VERSION_HEADER, CogniviumClient.PROTOCOL_VERSION);
            headers.put("Content-Type", "application/json");
            return new TransportResponse(200, headers, body);
        }
        @Override public void close() {}
    }

    private interface Action { void run() throws Exception; }
    private static void expect(ClientException.Kind kind, Action action) throws Exception {
        try { action.run(); }
        catch (ClientException error) {
            if (error.getKind() == kind) { return; }
            throw new AssertionError("wrong error " + error, error);
        }
        throw new AssertionError("expected " + kind);
    }
    private static void equal(Object expected, Object actual, String label) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(label + ": expected " + expected + ", got " + actual);
        }
    }
}
