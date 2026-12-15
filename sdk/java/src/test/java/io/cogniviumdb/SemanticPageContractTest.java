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

public final class SemanticPageContractTest {
    private static final BigInteger U64_MAX = new BigInteger("18446744073709551615");

    private SemanticPageContractTest() {}

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 1) { throw new AssertionError("semantic page contract required"); }
        String source = new String(Files.readAllBytes(Paths.get(arguments[0])),
                StandardCharsets.UTF_8);
        Map<String, Object> contract = JsonObjectParser.parse(source);
        @SuppressWarnings("unchecked")
        Map<String, Object> derived = (Map<String, Object>) contract.get("valid_derived");
        @SuppressWarnings("unchecked")
        Map<String, Object> projection = (Map<String, Object>) contract.get("valid_projection");

        SemanticDerivedPageRequest derivedRequest = SemanticDerivedPageRequest.defaults()
                .withSnapshotSeq(U64_MAX)
                .withContinuation((String) derived.get("continuation"))
                .withLimit(integer(derived, "limit"))
                .withMaximumExamined(integer(derived, "maximum_examined"))
                .withMaximumOutputBytes(integer(derived, "maximum_output_bytes"))
                .withDeadlineMillis(integer(derived, "deadline_ms"));
        String documentId = (String) derived.get("document_id");
        Endpoint derivedEndpoint = Endpoint.semanticDerivedPage(documentId, derivedRequest);
        equal(derived.get("path_and_query"), derivedEndpoint.pathAndQuery(), "derived path");
        equal(Integer.valueOf(derivedRequest.maximumOutputBytes()),
                Integer.valueOf(derivedEndpoint.maxResponseBytes()), "derived response cap");
        Reply derivedReply = new Reply((String) derived.get("body"));
        SemanticDerivedPage derivedPage = client(derivedReply)
                .semanticDerivedPage(documentId, derivedRequest);
        equal(U64_MAX, derivedPage.snapshotSeq(), "derived snapshot");
        equal(Integer.valueOf(3), Integer.valueOf(derivedPage.examined()), "derived examined");
        @SuppressWarnings("unchecked")
        Map<String, Object> statement = (Map<String, Object>) derivedPage.rows().get(0)
                .get("statement");
        @SuppressWarnings("unchecked")
        final Map<String, Object> future = (Map<String, Object>) statement.get("future");
        equal(new BigInteger("9007199254740993"), future.get("large"), "large integer");
        equal(new BigDecimal("1.25"), future.get("ratio"), "finite decimal");
        expectUnsupported(new Mutation() {
            @Override public void run() { future.put("mutated", Boolean.TRUE); }
        });
        equal(Integer.valueOf(1), Integer.valueOf(derivedReply.calls.get()), "single derived call");
        equal(Integer.valueOf(derivedRequest.maximumOutputBytes()),
                Integer.valueOf(derivedReply.maximum), "derived transport cap");

        ProjectionRowsPageRequest projectionRequest = ProjectionRowsPageRequest.defaults()
                .withGeneration(U64_MAX)
                .withContinuation((String) projection.get("continuation"))
                .withLimit(integer(projection, "limit"))
                .withMaximumExamined(integer(projection, "maximum_examined"))
                .withMaximumOutputBytes(integer(projection, "maximum_output_bytes"))
                .withDeadlineMillis(integer(projection, "deadline_ms"));
        String projectionSetId = (String) projection.get("projection_set_id");
        Endpoint projectionEndpoint = Endpoint.projectionRowsPage(projectionSetId,
                projectionRequest);
        equal(projection.get("path_and_query"), projectionEndpoint.pathAndQuery(),
                "projection path");
        Reply projectionReply = new Reply((String) projection.get("body"));
        ProjectionRowsPage projectionPage = client(projectionReply)
                .projectionRowsPage(projectionSetId, projectionRequest);
        equal(U64_MAX, projectionPage.snapshotSeq(), "projection snapshot");
        equal(U64_MAX, projectionPage.generation(), "projection generation");
        equal(Integer.valueOf(1), Integer.valueOf(projectionReply.calls.get()),
                "single projection call");

        invalidRequestsDoNotCallTransport();
        invalidResponsesFailClosed(contract, documentId, projectionSetId);
    }

    private static void invalidRequestsDoNotCallTransport() throws Exception {
        final Reply reply = new Reply("{}");
        final CogniviumClient client = client(reply);
        final SemanticDerivedPageRequest[] derived = new SemanticDerivedPageRequest[] {
            SemanticDerivedPageRequest.defaults().withSnapshotSeq(BigInteger.valueOf(-1)),
            SemanticDerivedPageRequest.defaults().withLimit(0),
            SemanticDerivedPageRequest.defaults().withLimit(65),
            SemanticDerivedPageRequest.defaults().withMaximumExamined(65537),
            SemanticDerivedPageRequest.defaults().withMaximumOutputBytes(2047),
            SemanticDerivedPageRequest.defaults().withDeadlineMillis(30001),
            SemanticDerivedPageRequest.defaults().withContinuation("bad=")
        };
        for (final SemanticDerivedPageRequest request : derived) {
            expect(ClientException.Kind.INVALID_REQUEST, new Action() {
                @Override public void run() throws Exception {
                    client.semanticDerivedPage("employee/a", request);
                }
            });
        }
        expect(ClientException.Kind.INVALID_REQUEST, new Action() {
            @Override public void run() throws Exception {
                client.projectionRowsPage("people/a",
                        ProjectionRowsPageRequest.defaults().withGeneration(BigInteger.ZERO));
            }
        });
        expect(ClientException.Kind.INVALID_REQUEST, new Action() {
            @Override public void run() throws Exception {
                client.semanticDerivedPage("", SemanticDerivedPageRequest.defaults());
            }
        });
        equal(Integer.valueOf(0), Integer.valueOf(reply.calls.get()), "invalid transport calls");
        client.close();
    }

    private static void invalidResponsesFailClosed(Map<String, Object> contract,
            final String documentId, final String projectionSetId) throws Exception {
        @SuppressWarnings("unchecked")
        List<Object> invalid = (List<Object>) contract.get("invalid_responses");
        for (Object raw : invalid) {
            @SuppressWarnings("unchecked")
            Map<String, Object> item = (Map<String, Object>) raw;
            final CogniviumClient client = client(new Reply((String) item.get("body")));
            final String name = (String) item.get("name");
            if ("derived".equals(item.get("kind"))) {
                expect(ClientException.Kind.PROTOCOL, name, new Action() {
                    @Override public void run() throws Exception {
                        client.semanticDerivedPage(documentId,
                                SemanticDerivedPageRequest.defaults().withMaximumExamined(5));
                    }
                });
            } else {
                expect(ClientException.Kind.PROTOCOL, name, new Action() {
                    @Override public void run() throws Exception {
                        client.projectionRowsPage(projectionSetId,
                                ProjectionRowsPageRequest.defaults().withMaximumExamined(5));
                    }
                });
            }
            client.close();
        }
    }

    private static int integer(Map<String, Object> value, String field) {
        return Integer.parseInt((String) value.get(field));
    }

    private static CogniviumClient client(Reply reply) throws Exception {
        return new CogniviumClient(ClientConfig.builder("https://db.example", "secret-token")
                .maxResponseBytes(SemanticPageCodec.MAXIMUM_OUTPUT_BYTES).build(), reply);
    }

    private static final class Reply implements HttpTransport {
        private final byte[] body;
        private final AtomicInteger calls = new AtomicInteger();
        private int maximum;

        Reply(String value) { body = value.getBytes(StandardCharsets.UTF_8); }

        @Override public TransportResponse exchange(TransportRequest request)
                throws ClientException {
            calls.incrementAndGet();
            maximum = request.maxResponseBytes();
            Map<String, String> headers = new LinkedHashMap<String, String>();
            headers.put(CogniviumClient.PROTOCOL_VERSION_HEADER, CogniviumClient.PROTOCOL_VERSION);
            headers.put("Content-Type", "application/json");
            return new TransportResponse(200, headers, body);
        }

        @Override public void close() {}
    }

    private interface Action { void run() throws Exception; }
    private interface Mutation { void run(); }

    private static void expect(ClientException.Kind kind, Action action) throws Exception {
        expect(kind, kind.toString(), action);
    }

    private static void expect(ClientException.Kind kind, String label, Action action)
            throws Exception {
        try { action.run(); }
        catch (ClientException error) {
            if (error.getKind() == kind) { return; }
            throw new AssertionError("wrong error " + error, error);
        }
        throw new AssertionError(label + ": expected " + kind);
    }

    private static void expectUnsupported(Mutation mutation) {
        try { mutation.run(); }
        catch (UnsupportedOperationException expected) { return; }
        throw new AssertionError("expected immutable semantic payload");
    }

    private static void equal(Object expected, Object actual, String label) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(label + ": expected " + expected + ", got " + actual);
        }
    }
}
