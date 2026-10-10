package io.cogniviumdb;

import java.io.IOException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static io.cogniviumdb.TransportTestSupport.*;

public final class TransportSpiContractTest {
    private TransportSpiContractTest() {}
    public static void main(String[] arguments) throws Exception {
        check("spi-admission-is-zero-exchanges", TransportSpiContractTest::admission);
        check("spi-snapshot-headers-deadline-and-redaction", TransportSpiContractTest::snapshot);
        check("spi-transport-failure-is-one-exchange", () -> {
            AtomicInteger observedExchanges = new AtomicInteger();
            try (CogniviumClient client = client(new Stub() {
                @Override public TransportResponse exchange(TransportRequest request) throws IOException {
                    observedExchanges.incrementAndGet(); throw new IOException("uncertain");
                }
            })) { rejects(ClientException.Kind.TRANSPORT, () -> client.ingest("key", "{}")); }
            equal(1, observedExchanges.get());
        });
        check("spi-deadline-is-rechecked-after-return", () -> {
            try (CogniviumClient client = client(new Stub() {
                @Override public TransportResponse exchange(TransportRequest request) throws ClientException {
                    try { Thread.sleep(30L); } catch (InterruptedException interrupted) { throw new AssertionError(interrupted); }
                    return reply(200, "{}", null);
                }
            })) { rejects(ClientException.Kind.TIMEOUT, () -> client.execute(Endpoint.query(), "{}", RequestOptions.defaults().withTimeoutMillis(5))); }
        });
        for (boolean declared : new boolean[] {false, true}) {
            check("spi-response-cap-" + declared, () -> {
                Stub stub = new Stub();
                stub.result = reply(200, declared ? "" : repeat("x", 65), declared ? "65" : null);
                try (CogniviumClient client = new CogniviumClient(ClientConfig.builder("https://example.invalid", "contract-token")
                        .maxResponseBytes(64).build(), stub)) { rejects(ClientException.Kind.RESPONSE_TOO_LARGE, () -> client.query("{}")); }
            });
        }
        for (int status : new int[] {302, 401, 403, 407, 503}) {
            check("spi-original-error-body-" + status, () -> {
                Stub stub = new Stub(); stub.result = reply(status, error(), null);
                try (CogniviumClient client = client(stub)) {
                    try { client.ingest("key", "{}"); throw new AssertionError("accepted error"); }
                    catch (ApiException failure) {
                        equal(status, failure.getStatus()); equal("UNAUTHORIZED", failure.getCode());
                        equal("original-trace", failure.getTraceId()); equal("original", failure.getDetails().get("kept"));
                        equal(error(), new String(failure.getRawBody(), java.nio.charset.StandardCharsets.UTF_8));
                    }
                }
                equal(1, stub.calls.get()); equal(1, stub.closes.get());
            });
        }
        check("spi-response-snapshot-and-validation", TransportSpiContractTest::responseSnapshot);
        check("spi-missing-version-and-media-type-are-rejected", () -> {
            Stub stub = new Stub(); stub.result = new TransportResponse(200, Collections.<String,String>emptyMap(), bytes("{}"));
            try (CogniviumClient client = client(stub)) { rejects(ClientException.Kind.PROTOCOL, () -> client.query("{}")); }
            Map<String,String> headers = headers(); headers.put("Content-Type", "text/html");
            stub = new Stub(); stub.result = new TransportResponse(200, headers, bytes("{}"));
            try (CogniviumClient client = client(stub)) { rejects(ClientException.Kind.PROTOCOL, () -> client.query("{}")); }
        });
    }
    private static void admission() throws Exception {
        Stub stub = new Stub();
        CogniviumClient client = new CogniviumClient(ClientConfig.builder("https://example.invalid", "contract-token")
                .maxRequestBytes(1).build(), stub);
        rejects(ClientException.Kind.INVALID_REQUEST, () -> client.execute(Endpoint.query(), (byte[])null, RequestOptions.defaults()));
        rejects(ClientException.Kind.INVALID_REQUEST, () -> client.ingest(null, "{}"));
        rejects(ClientException.Kind.INVALID_REQUEST, () -> client.execute(Endpoint.query(), "{}", RequestOptions.approved("approval-token")));
        rejects(ClientException.Kind.INVALID_REQUEST, () -> client.execute(Endpoint.query(), "{}", RequestOptions.defaults().withTimeoutMillis(30001)));
        rejects(ClientException.Kind.REQUEST_TOO_LARGE, () -> client.query("{}"));
        equal(0, stub.calls.get()); client.close(); client.close();
        rejects(ClientException.Kind.INVALID_REQUEST, () -> client.query("{}")); equal(1, stub.closes.get());
        Stub malformed = new Stub();
        try (CogniviumClient invalid = new CogniviumClient(ClientConfig.builder("https://example.invalid", "bad-token-\ud800").build(), malformed)) {
            rejects(ClientException.Kind.INVALID_REQUEST, () -> invalid.query("{}"));
        }
        equal(0, malformed.calls.get());
    }
    private static void snapshot() throws Exception {
        AtomicReference<TransportRequest> observed = new AtomicReference<TransportRequest>();
        Stub stub = new Stub() {
            @Override public TransportResponse exchange(TransportRequest request) throws IOException, ClientException {
                observed.set(request); return super.exchange(request);
            }
        };
        byte[] body = bytes("{\"secret\":1}");
        try (CogniviumClient client = client(stub)) { client.execute(Endpoint.ingest(), body, RequestOptions.idempotent("key").withTimeoutMillis(500)); }
        body[0] = 'x'; TransportRequest request = observed.get(); byte[] copy = request.body(); copy[0] = 'x';
        equal("{\"secret\":1}", new String(request.body(), java.nio.charset.StandardCharsets.UTF_8));
        equal("Bearer contract-token", request.headers().get("Authorization")); equal("key", request.headers().get("Idempotency-Key"));
        equal("POST", request.method()); equal("/v1/knowledge/external-observations", request.pathAndQuery()); equal(5000, request.connectTimeoutMillis());
        if (request.deadlineNanos() - System.nanoTime() > 500000000L) { throw new AssertionError("deadline widened"); }
        try { request.headers().put("X-Test", "bad"); throw new AssertionError("mutable headers"); }
        catch (UnsupportedOperationException expected) { /* immutable */ }
        if (request.toString().contains("contract-token") || request.toString().contains("secret")) { throw new AssertionError("leak"); }
        equal(1, stub.calls.get()); equal(1, stub.closes.get());
    }
    private static void responseSnapshot() throws Exception {
        Map<String,String> headers = headers(); byte[] body = bytes("secret");
        TransportResponse response = new TransportResponse(200, headers, body);
        headers.clear(); body[0] = 'x'; response.body()[0] = 'y';
        equal("secret", new String(response.body(), java.nio.charset.StandardCharsets.UTF_8));
        equal("1", response.header("X-Cognivium-Protocol-Version"));
        if (response.toString().contains("secret")) { throw new AssertionError("leak"); }
        Map<String,String> duplicate = headers(); duplicate.put("content-type", "application/json");
        rejects(ClientException.Kind.PROTOCOL, () -> new TransportResponse(200, duplicate, bytes("{}")));
        rejects(ClientException.Kind.PROTOCOL, () -> new TransportResponse(101, headers(), bytes("")));
        Map<String,String> bad = headers(); bad.put("X-Test", "\r\nsecret");
        rejects(ClientException.Kind.PROTOCOL, () -> new TransportResponse(200, bad, bytes("")));
        Map<String,String> huge = headers(); huge.put("X-Test", repeat("x",32769));
        rejects(ClientException.Kind.PROTOCOL, () -> new TransportResponse(200, huge, bytes("")));
    }
    static Map<String,String> headers() {
        Map<String,String> result = new LinkedHashMap<String,String>();
        result.put("Content-Type", "application/json"); result.put("X-Cognivium-Protocol-Version", "1"); return result;
    }
    static TransportResponse reply(int status, String body, String length) throws ClientException {
        Map<String,String> headers = headers(); if (length != null) { headers.put("Content-Length", length); }
        return new TransportResponse(status, headers, bytes(body));
    }
    private static CogniviumClient client(HttpTransport transport) throws ClientException {
        return new CogniviumClient(ClientConfig.builder("https://example.invalid", "contract-token").build(), transport);
    }
    static class Stub implements HttpTransport {
        final AtomicInteger calls = new AtomicInteger(); final AtomicInteger closes = new AtomicInteger();
        TransportResponse result;
        @Override public TransportResponse exchange(TransportRequest request) throws IOException, ClientException {
            calls.incrementAndGet(); return result == null ? reply(200, "{}", null) : result;
        }
        @Override public void close() { closes.incrementAndGet(); }
    }
}
