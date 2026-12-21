package io.cogniviumdb;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

public final class ClientContractTest {
    private ClientContractTest() {}

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 1) {
            throw new AssertionError("golden contract path is required");
        }
        goldenPaths(arguments[0]);
        sqlContract(Files.readAllBytes(Paths.get(arguments[0]).resolveSibling("v1-sql.json")));
        credentialOracle(Paths.get(arguments[0]).resolveSibling("v1-credentials.json").toString());
        configurationAndRedaction();
        approvalOptionsRedaction();
        governanceCredentialBoundary();
        httpContract();
        timeoutIsNotRetried();
    }

    @SuppressWarnings("unchecked")
    private static void sqlContract(byte[] data) throws Exception {
        Map<String, Object> sample = JsonObjectParser.parseGeneralExact(data, 16384, 512, 16);
        final Map<String, Object> http = (Map<String, Object>) sample.get("http");
        final Map<String, Object> query = (Map<String, Object>) sample.get("request");
        final Map<String, Object> result = (Map<String, Object>) sample.get("response");
        final AtomicInteger calls = new AtomicInteger();
        HttpTransport transport = new HttpTransport() {
            @Override public TransportResponse exchange(TransportRequest request) throws ClientException {
                calls.incrementAndGet();
                equal(http.get("method"), request.method(), "SQL method");
                equal(http.get("path"), request.pathAndQuery(), "SQL path");
                for (String name : request.headers().keySet()) {
                    if ("Idempotency-Key".equalsIgnoreCase(name)) {
                        throw new AssertionError("unexpected SQL idempotency key");
                    }
                }
                equal(query, JsonObjectParser.parseGeneralExact(request.body(), 16384, 512, 16),
                        "SQL request snapshot and budgets");
                Map<String, String> headers = new LinkedHashMap<String, String>();
                headers.put(CogniviumClient.PROTOCOL_VERSION_HEADER, CogniviumClient.PROTOCOL_VERSION);
                headers.put("Content-Type", "application/json");
                return new TransportResponse(200, headers, GrpcJson.encodeQuery(result));
            }

            @Override public void close() {}
        };
        try (CogniviumClient client = new CogniviumClient(
                ClientConfig.builder("https://db.example", "reader-key").build(), transport)) {
            Response response = client.querySql(new String(GrpcJson.encodeQuery(query), StandardCharsets.UTF_8));
            equal(result, JsonObjectParser.parseGeneralExact(response.getBody(), 16384, 512, 16),
                    "SQL result with repeated rows");
            equal(Integer.valueOf(1), Integer.valueOf(calls.get()), "SQL call count");
        }
    }

    private static void approvalOptionsRedaction() {
        String rendered = RequestOptions.approved("approval-secret-token").toString();
        if (!rendered.contains("[REDACTED]") || rendered.contains("approval-secret-token")) {
            throw new AssertionError("approval token leaked from RequestOptions.toString");
        }
    }

    private static void credentialOracle(String path) throws Exception {
        String source = new String(Files.readAllBytes(Paths.get(path)), StandardCharsets.UTF_8);
        Map<String, Object> root = JsonObjectParser.parse(source);
        equal("1", root.get("schema_version"), "credential schema version");
        @SuppressWarnings("unchecked")
        List<Object> cases = (List<Object>) root.get("cases");
        for (Object raw : cases) {
            @SuppressWarnings("unchecked")
            Map<String, Object> item = (Map<String, Object>) raw;
            int repeat = item.containsKey("repeat")
                    ? Integer.parseInt((String) item.get("repeat")) : 1;
            String value = repeat((String) item.get("value"), repeat);
            equal(item.get("valid"), Boolean.valueOf(BearerCredentials.valid(value)),
                    "credential case " + item.get("name"));
        }
    }

    private static void governanceCredentialBoundary() throws Exception {
        final String maximum = repeat('a', BearerCredentials.MAXIMUM_BYTES);
        final AtomicInteger calls = new AtomicInteger();
        HttpTransport transport = new HttpTransport() {
            @Override public TransportResponse exchange(TransportRequest request) throws ClientException {
                calls.incrementAndGet();
                equal("Bearer " + maximum, request.headers().get("Authorization"),
                        "maximum primary credential");
                equal("Bearer " + maximum,
                        request.headers().get("X-Cognivium-Approval-Authorization"),
                        "maximum approval credential");
                Map<String, String> headers = new LinkedHashMap<String, String>();
                headers.put(CogniviumClient.PROTOCOL_VERSION_HEADER, CogniviumClient.PROTOCOL_VERSION);
                headers.put("Content-Type", "application/json");
                return new TransportResponse(200, headers, "{}".getBytes(StandardCharsets.UTF_8));
            }

            @Override public void close() {}
        };
        CogniviumClient client = new CogniviumClient(
                ClientConfig.builder("https://db.example", maximum).build(), transport);
        client.releaseDeletionHold("deletion:1:a", maximum, "{\"reason\":\"complete\"}");
        equal(Integer.valueOf(1), Integer.valueOf(calls.get()), "governance transport calls");
        expectClientKind(ClientException.Kind.INVALID_REQUEST, new CheckedAction() {
            @Override public void run() throws Exception {
                client.establishDeletionHold(
                        "deletion:1:a", "approval=token", "{\"reason\":\"legal\"}");
            }
        });
        equal(Integer.valueOf(1), Integer.valueOf(calls.get()),
                "invalid governance transport calls");
        client.close();
    }

    private static void goldenPaths(String path) throws Exception {
        String source = new String(Files.readAllBytes(Paths.get(path)), StandardCharsets.UTF_8);
        Map<String, Object> root = JsonObjectParser.parse(source);
        equal("1", root.get("protocol_version"), "protocol version");
        Endpoint sql = Endpoint.querySql();
        equal("POST", sql.method(), "SQL query method");
        equal("/v1/query/sql", sql.pathAndQuery(), "SQL query path");
        if (sql.requiresIdempotency()) {
            throw new AssertionError("SQL query must not require an idempotency key");
        }
        Endpoint queryPage = Endpoint.queryPage();
        equal("POST", queryPage.method(), "query page method");
        equal("/v1/query/pages", queryPage.pathAndQuery(), "query page path");
        if (queryPage.requiresIdempotency()) {
            throw new AssertionError("query page must not require an idempotency key");
        }
        Endpoint index = Endpoint.buildIndexGeneration();
        equal("POST", index.method(), "index build method");
        equal("/v1/indexes/generations", index.pathAndQuery(), "index build path");
        if (!index.requiresIdempotency()) {
            throw new AssertionError("index build omitted idempotency requirement");
        }
        index = Endpoint.activeIndexGeneration("claim/fulltext");
        equal("/v1/indexes/claim%2Ffulltext/active-generation", index.pathAndQuery(),
                "active index path");
        index = Endpoint.indexGeneration("claim-fulltext",
                new BigInteger("18446744073709551615"));
        equal("/v1/indexes/claim-fulltext/generations/18446744073709551615",
                index.pathAndQuery(), "exact index path");
        expectClientKind(ClientException.Kind.INVALID_REQUEST, new CheckedAction() {
            @Override public void run() throws Exception {
                Endpoint.indexGeneration("claim-fulltext", BigInteger.ZERO);
            }
        });
        expectClientKind(ClientException.Kind.INVALID_REQUEST, new CheckedAction() {
            @Override public void run() throws Exception {
                Endpoint.activeIndexGeneration("bad\nindex");
            }
        });
        for (Endpoint mutation : new Endpoint[] {
                Endpoint.activateIndexGeneration("claim-fulltext"),
                Endpoint.rollbackIndexGeneration("claim-fulltext"),
                Endpoint.reclaimIndexGenerations("claim-fulltext")}) {
            if (!mutation.requiresIdempotency() || !"POST".equals(mutation.method())) {
                throw new AssertionError("index mutation contract differs");
            }
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> resource = (Map<String, Object>) root.get("resource_path");
        Endpoint endpoint = Endpoint.getResource((String) resource.get("id"),
                Long.valueOf((String) resource.get("snapshot_seq")));
        equal(resource.get("path_and_query"), endpoint.pathAndQuery(), "resource path");
        @SuppressWarnings("unchecked")
        Map<String, Object> outbox = (Map<String, Object>) root.get("outbox_path");
        endpoint = Endpoint.outbox((String) outbox.get("consumer"),
                Long.valueOf((String) outbox.get("after_seq")),
                Integer.valueOf((String) outbox.get("limit")));
        equal(outbox.get("path_and_query"), endpoint.pathAndQuery(), "outbox path");
        endpoint = Endpoint.searchMemories();
        equal("POST", endpoint.method(), "memory search method");
        equal("/v1/memories/search", endpoint.pathAndQuery(), "memory search path");
        if (endpoint.requiresIdempotency()) {
            throw new AssertionError("memory search unexpectedly requires idempotency");
        }
        endpoint = Endpoint.recordMemoryFeedback();
        equal("POST", endpoint.method(), "memory feedback write method");
        equal("/v1/memory-feedback", endpoint.pathAndQuery(), "memory feedback write path");
        if (!endpoint.requiresIdempotency()) {
            throw new AssertionError("memory feedback write omitted idempotency");
        }
        endpoint = Endpoint.recordReviewedMemoryFeedback();
        equal("/v1/memory-feedback/reviewed", endpoint.pathAndQuery(), "reviewed memory feedback path");
        endpoint = Endpoint.searchMemoryFeedback();
        equal("/v1/memory-feedback/search", endpoint.pathAndQuery(), "memory feedback search path");
        endpoint = Endpoint.getMemoryFeedback("feedback/a?b");
        equal("GET", endpoint.method(), "memory feedback point method");
        equal("/v1/memory-feedback/feedback%2Fa%3Fb", endpoint.pathAndQuery(), "memory feedback point path");
        endpoint = Endpoint.adjudicateMemoryFeedback("feedback/a?b");
        equal("POST", endpoint.method(), "memory feedback adjudication method");
        equal("/v1/memory-feedback/feedback%2Fa%3Fb/adjudications",
                endpoint.pathAndQuery(), "memory feedback adjudication path");
        if (!endpoint.requiresIdempotency()) {
            throw new AssertionError("memory feedback adjudication omitted idempotency");
        }
        endpoint = Endpoint.getMemoryFeedbackAdjudication("feedback/a?b");
        equal("GET", endpoint.method(), "memory feedback adjudication current method");
        equal("/v1/memory-feedback/feedback%2Fa%3Fb/adjudication",
                endpoint.pathAndQuery(), "memory feedback adjudication current path");
        endpoint = Endpoint.searchMemoryFeedbackAdjudications("feedback/a?b");
        equal("POST", endpoint.method(), "memory feedback adjudication history method");
        equal("/v1/memory-feedback/feedback%2Fa%3Fb/adjudications/search",
                endpoint.pathAndQuery(), "memory feedback adjudication history path");
        if (endpoint.requiresIdempotency()) {
            throw new AssertionError("memory feedback adjudication history requires idempotency");
        }
        endpoint = Endpoint.consolidateMemory();
        equal("/v1/memory-consolidations", endpoint.pathAndQuery(), "memory consolidation path");
        if (!endpoint.requiresIdempotency()) {
            throw new AssertionError("memory consolidation omitted idempotency");
        }
        endpoint = Endpoint.getMemoryConsolidation("proof/a?b");
        equal("GET", endpoint.method(), "memory consolidation point method");
        equal("/v1/memory-consolidations/proof%2Fa%3Fb", endpoint.pathAndQuery(), "memory consolidation point path");
        @SuppressWarnings("unchecked")
        Map<String, Object> claimBatch = (Map<String, Object>) root.get("claim_batch_transition_path");
        endpoint = Endpoint.batchTransitionClaims();
        equal(claimBatch.get("method"), endpoint.method(), "claim batch transition method");
        equal(claimBatch.get("path_and_query"), endpoint.pathAndQuery(), "claim batch transition path");
        if (endpoint.requiresIdempotency() != ((Boolean) claimBatch.get("requires_idempotency")).booleanValue()) {
            throw new AssertionError("claim batch transition idempotency contract mismatch");
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> contradiction = (Map<String, Object>) root.get("contradiction_open_path");
        endpoint = Endpoint.openContradiction();
        equal(contradiction.get("method"), endpoint.method(), "contradiction open method");
        equal(contradiction.get("path_and_query"), endpoint.pathAndQuery(), "contradiction open path");
        if (endpoint.requiresIdempotency() != ((Boolean) contradiction.get("requires_idempotency")).booleanValue()) {
            throw new AssertionError("contradiction open idempotency contract mismatch");
        }
        endpoint = Endpoint.resolveContradiction("contradiction:a/b?x");
        equal("/v1/knowledge/contradictions/contradiction:a%2Fb%3Fx/resolutions",
                endpoint.pathAndQuery(), "contradiction resolution path");
        if (!endpoint.requiresIdempotency()) {
            throw new AssertionError("contradiction resolution omitted idempotency requirement");
        }
        endpoint = Endpoint.getContradiction("contradiction:a/b", Long.valueOf(7));
        equal("/v1/knowledge/contradictions/contradiction:a%2Fb?snapshot_seq=7",
                endpoint.pathAndQuery(), "contradiction lookup path");
        endpoint = Endpoint.contradictionsForClaim(
                "claim:a/b", true, "system:cursor/a", 256);
        equal("/v1/knowledge/contradictions?claim_id=claim:a%2Fb&include_resolved=true&max_rows=256&after=system:cursor%2Fa",
                endpoint.pathAndQuery(), "contradiction page path");
        expectClientKind(ClientException.Kind.INVALID_REQUEST, new CheckedAction() {
            @Override public void run() throws Exception {
                Endpoint.contradictionsForClaim("claim:a", false, null, 0);
            }
        });
        expectClientKind(ClientException.Kind.INVALID_REQUEST, new CheckedAction() {
            @Override public void run() throws Exception {
                Endpoint.contradictionsForClaim("claim:a", false, null, 257);
            }
        });
        @SuppressWarnings("unchecked")
        Map<String, Object> memoryTtl = (Map<String, Object>) root.get("memory_ttl_reap_path");
        endpoint = Endpoint.reapExpiredMemories();
        equal(memoryTtl.get("method"), endpoint.method(), "memory TTL reaper method");
        equal(memoryTtl.get("path_and_query"), endpoint.pathAndQuery(), "memory TTL reaper path");
        if (endpoint.requiresIdempotency() != ((Boolean) memoryTtl.get("requires_idempotency")).booleanValue()) {
            throw new AssertionError("memory TTL reaper idempotency contract mismatch");
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> retention = (Map<String, Object>) root.get("artifact_retention_reap_path");
        endpoint = Endpoint.reapRetainedArtifacts();
        equal(retention.get("method"), endpoint.method(), "Artifact retention reaper method");
        equal(retention.get("path_and_query"), endpoint.pathAndQuery(), "Artifact retention reaper path");
        if (endpoint.requiresIdempotency() != ((Boolean) retention.get("requires_idempotency")).booleanValue()) {
            throw new AssertionError("Artifact retention reaper idempotency contract mismatch");
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> deletion = (Map<String, Object>) root.get("deletion_record_path");
        endpoint = Endpoint.getDeletionRecord((String) deletion.get("id"));
        equal(deletion.get("path_and_query"), endpoint.pathAndQuery(), "deletion record path");
        equal("GET", endpoint.method(), "deletion record method");
        @SuppressWarnings("unchecked")
        Map<String, Object> hold = (Map<String, Object>) root.get("deletion_hold_paths");
        endpoint = Endpoint.establishDeletionHold((String) hold.get("id"));
        equal(hold.get("establish"), endpoint.pathAndQuery(), "deletion hold establish path");
        if (!endpoint.requiresApproval()) {
            throw new AssertionError("deletion hold establish omitted approval requirement");
        }
        endpoint = Endpoint.releaseDeletionHold((String) hold.get("id"));
        equal(hold.get("release"), endpoint.pathAndQuery(), "deletion hold release path");
        if (!endpoint.requiresApproval()) {
            throw new AssertionError("deletion hold release omitted approval requirement");
        }
    }

    private static void configurationAndRedaction() throws Exception {
        expectClientKind(ClientException.Kind.CONFIGURATION, new CheckedAction() {
            @Override public void run() throws Exception {
                ClientConfig.builder("http://example.com", "secret-token")
                        .allowInsecureLoopback(true).build();
            }
        });
        ClientConfig config = ClientConfig.builder("https://db.example", "secret-token").build();
        expectClientKind(ClientException.Kind.CONFIGURATION, new CheckedAction() {
            @Override public void run() throws Exception {
                ClientConfig.builder("https://db.example", "token密钥123").build();
            }
        });
        CogniviumClient client = new CogniviumClient(config);
        if (config.toString().contains("secret-token") || client.toString().contains("secret-token")) {
            throw new AssertionError("token leaked from toString");
        }
        client.close();
        expectClientKind(ClientException.Kind.INVALID_REQUEST, new CheckedAction() {
            @Override public void run() throws Exception {
                client.query("{}");
            }
        });
        expectClientKind(ClientException.Kind.PROTOCOL, new CheckedAction() {
            @Override public void run() throws Exception {
                JsonObjectParser.parse("{\"x\":null,\"x\":1}");
            }
        });
        expectClientKind(ClientException.Kind.PROTOCOL, new CheckedAction() {
            @Override public void run() throws Exception {
                JsonObjectParser.parse("{\"x\":١}");
            }
        });
    }

    private static void httpContract() throws Exception {
        final AtomicInteger queryCalls = new AtomicInteger();
        final byte[] error = ("{\"code\":\"STORAGE_BACKPRESSURE\",\"retryable\":true,"
                + "\"message\":\"设备繁忙\",\"trace_id\":\"trace-1\","
                + "\"details\":{\"class\":\"interactive\"},\"future_field\":\"kept\"}")
                .getBytes(StandardCharsets.UTF_8);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/query", new HttpHandler() {
            @Override public void handle(HttpExchange exchange) throws IOException {
                queryCalls.incrementAndGet();
                equal("1", exchange.getRequestHeaders().getFirst(CogniviumClient.PROTOCOL_VERSION_HEADER), "request version");
                if ("Bearer secret-token".equals(exchange.getRequestHeaders().getFirst("Authorization"))) {
                    respond(exchange, 503, error, true);
                } else {
                    byte[] unauthorized = ("{\"code\":\"UNAUTHORIZED\",\"retryable\":false,"
                            + "\"message\":\"unauthorized\",\"trace_id\":\"trace-auth\",\"details\":{}}")
                            .getBytes(StandardCharsets.UTF_8);
                    respond(exchange, 401, unauthorized, true);
                }
            }
        });
        server.createContext("/v1/retrieval/graph-rag", new HttpHandler() {
            @Override public void handle(HttpExchange exchange) throws IOException {
                respond(exchange, 200, new byte[65], true);
            }
        });
        server.createContext("/v1/resources/deletions/", new HttpHandler() {
            @Override public void handle(HttpExchange exchange) throws IOException {
                equal("Bearer secret-token", exchange.getRequestHeaders().getFirst("Authorization"), "primary governance credential");
                equal("Bearer approval-token", exchange.getRequestHeaders().getFirst("X-Cognivium-Approval-Authorization"), "approval governance credential");
                respond(exchange, 200, "{}".getBytes(StandardCharsets.UTF_8), true);
            }
        });
        server.start();
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            CogniviumClient client = new CogniviumClient(ClientConfig.builder(base, "secret-token")
                    .allowInsecureLoopback(true).maxRequestBytes(64).maxResponseBytes(4096).build());
            try {
                client.query("{\"cypher\":\"RETURN 1\"}");
                throw new AssertionError("server error accepted");
            } catch (ApiException failure) {
                equal("STORAGE_BACKPRESSURE", failure.getCode(), "error code");
                equal("interactive", failure.getDetails().get("class"), "error detail");
                if (!failure.isRetryable() || !new String(failure.getRawBody(), StandardCharsets.UTF_8).contains("future_field")) {
                    throw new AssertionError("error fidelity lost");
                }
            }
            expectClientKind(ClientException.Kind.REQUEST_TOO_LARGE, new CheckedAction() {
                @Override public void run() throws Exception {
                    client.query("{\"cypher\":\"" + repeat('x', 80) + "\"}");
                }
            });
            expectClientKind(ClientException.Kind.RESPONSE_TOO_LARGE, new CheckedAction() {
                @Override public void run() throws Exception {
                    CogniviumClient bounded = new CogniviumClient(ClientConfig.builder(base, "secret-token")
                            .allowInsecureLoopback(true).maxResponseBytes(64).build());
                    bounded.graphRag("{}");
                }
            });
            client.establishDeletionHold("deletion:1:abc", "approval-token", "{\"reason\":\"secret\"}");
            expectClientKind(ClientException.Kind.INVALID_REQUEST, new CheckedAction() {
                @Override public void run() throws Exception {
                    client.execute(Endpoint.query(), "{}", RequestOptions.approved("approval-token"));
                }
            });
            final Endpoint get = Endpoint.getResource("id", null);
            expectClientKind(ClientException.Kind.INVALID_REQUEST, new CheckedAction() {
                @Override public void run() throws Exception {
                    client.execute(get, "{}", RequestOptions.defaults());
                }
            });
            CogniviumClient unauthorized = new CogniviumClient(ClientConfig.builder(base, "wrong-token")
                    .allowInsecureLoopback(true).build());
            try {
                unauthorized.query("{}");
                throw new AssertionError("authorization failure accepted");
            } catch (ApiException failure) {
                equal("UNAUTHORIZED", failure.getCode(), "authorization error code");
            } finally {
                unauthorized.close();
            }
            equal(Integer.valueOf(2), Integer.valueOf(queryCalls.get()), "query call count");
        } finally {
            server.stop(0);
        }
    }

    private static void timeoutIsNotRetried() throws Exception {
        final AtomicInteger calls = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/query", new HttpHandler() {
            @Override public void handle(HttpExchange exchange) throws IOException {
                calls.incrementAndGet();
                try {
                    Thread.sleep(100L);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                respond(exchange, 200, "{}".getBytes(StandardCharsets.UTF_8), true);
            }
        });
        server.start();
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            final CogniviumClient client = new CogniviumClient(ClientConfig.builder(base, "secret-token")
                    .allowInsecureLoopback(true).requestTimeoutMillis(1000).build());
            expectClientKind(ClientException.Kind.TIMEOUT, new CheckedAction() {
                @Override public void run() throws Exception {
                    client.execute(Endpoint.query(), "{}", RequestOptions.defaults().withTimeoutMillis(10));
                }
            });
            Thread.sleep(120L);
            equal(Integer.valueOf(1), Integer.valueOf(calls.get()), "retry count");
        } finally {
            server.stop(0);
        }
    }

    private static void respond(HttpExchange exchange, int status, byte[] body, boolean version) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        if (version) {
            exchange.getResponseHeaders().set(CogniviumClient.PROTOCOL_VERSION_HEADER, "1");
        }
        exchange.sendResponseHeaders(status, body.length);
        try (OutputStream output = exchange.getResponseBody()) {
            output.write(body);
        }
    }

    private static String repeat(char value, int count) {
        StringBuilder output = new StringBuilder(count);
        for (int index = 0; index < count; index++) {
            output.append(value);
        }
        return output.toString();
    }

    private static String repeat(String value, int count) {
        StringBuilder output = new StringBuilder(value.length() * count);
        for (int index = 0; index < count; index++) {
            output.append(value);
        }
        return output.toString();
    }

    private static void expectClientKind(ClientException.Kind kind, CheckedAction action) throws Exception {
        try {
            action.run();
            throw new AssertionError("expected client failure " + kind);
        } catch (ClientException failure) {
            equal(kind, failure.getKind(), "client failure kind");
        }
    }

    private static void equal(Object expected, Object actual, String name) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(name + ": expected " + expected + ", got " + actual);
        }
    }

    private interface CheckedAction {
        void run() throws Exception;
    }
}
