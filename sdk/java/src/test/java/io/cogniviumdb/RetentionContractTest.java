package io.cogniviumdb;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/** Named, dependency-free checks; each executed case reports its own outcome. */
public final class RetentionContractTest {
    private static int passed;
    private static Map<String, Object> fixture;
    private RetentionContractTest() {}
    private interface Action { void run() throws Exception; }
    private static void check(String name, Action action) throws Exception {
        action.run(); passed++; System.out.println("PASS " + name);
    }
    private static void equal(Object expected, Object actual) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError("expected " + expected + ", got " + actual);
        }
    }
    private static void rejects(ClientException.Kind kind, Action action) throws Exception {
        try { action.run(); } catch (ClientException error) {
            equal(kind, error.getKind()); return;
        }
        throw new AssertionError("expected " + kind);
    }
    private static Map<String, Object> exact(String text) throws ClientException {
        return JsonObjectParser.parseExact(text.getBytes(StandardCharsets.UTF_8));
    }
    private static Map<String, Object> copy(Object value) throws ClientException {
        return exact(json(value));
    }
    private static String json(Object value) {
        if (value == null) { return "null"; }
        if (value instanceof String) {
            return "\"" + ((String) value).replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
        }
        if (value instanceof Map) {
            StringBuilder out = new StringBuilder("{");
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                if (out.length() > 1) { out.append(','); }
                out.append(json(entry.getKey())).append(':').append(json(entry.getValue()));
            }
            return out.append('}').toString();
        }
        if (value instanceof List) {
            StringBuilder out = new StringBuilder("[");
            for (Object element : (List<?>) value) {
                if (out.length() > 1) { out.append(','); }
                out.append(json(element));
            }
            return out.append(']').toString();
        }
        return value.toString();
    }
    private static String repeat(String text, int count) {
        StringBuilder value = new StringBuilder();
        for (int index = 0; index < count; index++) { value.append(text); }
        return value.toString();
    }
    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) { return (Map<String, Object>) value; }

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 1) { throw new AssertionError("retention fixture path required"); }
        fixture = JsonObjectParser.parseExact(Files.readAllBytes(Paths.get(arguments[0])));
        check("golden-endpoints-u64", RetentionContractTest::golden);
        exactRejections();
        requestRejections();
        dtoRejections();
        cursorRejections();
        check("maximum-legal-page-and-immutable-rows", RetentionContractTest::maximumPage);
        check("typed-http-and-readonly-options", RetentionContractTest::typedHttp);
        for (boolean declared : new boolean[] {false, true}) {
            check(declared ? "declared-operation-cap" : "chunked-operation-cap", () -> cap(declared, 0));
        }
        check("configured-smaller-cap", () -> cap(false, 64));
        check("total-deadline-drip-stream", RetentionContractTest::dripDeadline);
        System.out.println("RETENTION_CASES=" + passed);
    }

    private static void golden() throws Exception {
        List<?> endpoints = (List<?>) fixture.get("endpoints");
        Endpoint[] actual = {Endpoint.retentionGenerations(null), Endpoint.retentionGeneration(RetentionCodec.U64_MAX, null),
                Endpoint.retentionHealth(null)};
        for (int index = 0; index < actual.length; index++) {
            equal(map(endpoints.get(index)).get("path_and_query"), actual[index].pathAndQuery());
            equal("GET", actual[index].method());
            equal(Endpoint.BodyPolicy.FORBIDDEN, actual[index].bodyPolicy());
            equal(Boolean.FALSE, Boolean.valueOf(actual[index].requiresIdempotency() || actual[index].requiresApproval()));
        }
        RetentionGenerationMetadata metadata = RetentionCodec.metadata(fixture.get("metadata"));
        equal(RetentionCodec.U64_MAX, metadata.generation()); equal(RetentionCodec.U64_MAX, metadata.targetSeq());
        equal(null, metadata.artifactBytes());
        RetentionHealthResponse health = RetentionCodec.health(fixture.get("health"));
        equal(RetentionCodec.U64_MAX, health.catalogRevision()); equal(RetentionCodec.U64_MAX, health.providerConfigBytes());
        equal(RetentionRuntimePhase.UNAVAILABLE, health.runtimePhase());
        equal(RetentionCodec.U64_MAX, exact("{\"n\":18446744073709551615}").get("n"));
        equal("1", JsonObjectParser.parse("{\"n\":1}").get("n"));
        equal("1", exact("{\"n\":\"1\"}").get("n"));
        equal(actual[1].pathAndQuery(), Endpoint.retentionGeneration("18446744073709551615", null).pathAndQuery());
    }
    private static void exactRejections() throws Exception {
        String[] bodies = {"{\"n\":18446744073709551616}", "{\"n\":-1}", "{\"n\":-0}", "{\"n\":1.0}",
                "{\"n\":1e0}", "{\"n\":01}", "{\"n\":null,\"n\":1}", "{\"n\":1,\"\\u006e\":2}",
                "{}{}", "{\"n\":}", "{\"n\":\"\\ud800\"}", "{\"n\":" + repeat("[",16) + repeat("]",16) + "}",
                "{\"n\":[" + repeat("0,",16384) + "0]}"};
        String[] names = {"overflow", "negative", "negative-zero", "float", "exponent", "leading-zero",
                "duplicate-null", "escaped-duplicate", "trailing", "malformed", "unpaired-surrogate", "depth", "nodes"};
        for (int index = 0; index < bodies.length; index++) {
            final String body = bodies[index];
            check("exact-" + names[index], () -> rejects(ClientException.Kind.PROTOCOL, () -> exact(body)));
        }
        check("exact-utf8", () -> rejects(ClientException.Kind.PROTOCOL,
                () -> JsonObjectParser.parseExact(new byte[] {'{', '"', 'n', '"', ':', '"', (byte) 255, '"', '}'})));
        check("exact-byte-bound", () -> rejects(ClientException.Kind.PROTOCOL, () -> exact("{}" + repeat(" ",131071))));
        check("exact-legal-depth", () -> exact("{\"n\":" + repeat("[",15) + repeat("]",15) + "}"));
    }
    private static void requestRejections() throws Exception {
        RetentionGenerationsRequest defaults = RetentionGenerationsRequest.defaults();
        RetentionGenerationsRequest[] requests = {defaults.withLimit(0), defaults.withLimit(257),
                defaults.withMaximumExamined(0), defaults.withMaximumExamined(4097),
                defaults.withMaximumOutputBytes(2047), defaults.withMaximumOutputBytes(131073),
                defaults.withDeadlineMillis(0), defaults.withDeadlineMillis(30001),
                defaults.withContinuation(""), defaults.withContinuation("{}"), defaults.withContinuation(repeat(" ",513))};
        String[] names = {"limit-zero","limit-high","work-zero","work-high","bytes-low","bytes-high",
                "deadline-zero","deadline-high","cursor-empty","cursor-shape","cursor-large"};
        for (int index = 0; index < requests.length; index++) {
            final RetentionGenerationsRequest request = requests[index];
            check("request-" + names[index], () -> rejects(ClientException.Kind.INVALID_REQUEST, () -> Endpoint.retentionGenerations(request)));
        }
        for (String generation : new String[] {"0","-1","+1","01","1.0","1e0","18446744073709551616","１"}) {
            check("generation-" + generation, () -> rejects(ClientException.Kind.INVALID_REQUEST,
                    () -> Endpoint.retentionGeneration(generation, null)));
        }
        check("generation-null", () -> rejects(ClientException.Kind.INVALID_REQUEST,
                () -> Endpoint.retentionGeneration((BigInteger) null, null)));
        check("health-deadline", () -> rejects(ClientException.Kind.INVALID_REQUEST,
                () -> Endpoint.retentionHealth(RetentionReadRequest.defaults().withDeadlineMillis(30001))));
        check("request-token-utf8-overflow", () -> rejects(ClientException.Kind.INVALID_REQUEST,
                () -> Endpoint.retentionGenerations(defaults.withContinuation(repeat("中",200)))));
        check("request-token-large-string-preflight", () -> rejects(ClientException.Kind.INVALID_REQUEST,
                () -> Endpoint.retentionGenerations(defaults.withContinuation(repeat(" ",1048576)))));
    }
    private static void dtoRejections() throws Exception {
        String[] names = {"unknown","missing","string-number","bool-number","zero","state","nullable-string","flag-number"};
        for (String name : names) {
            check("metadata-" + name, () -> {
                Map<String, Object> item = copy(fixture.get("metadata"));
                switch (name) {
                    case "unknown": item.put("extra", null); break;
                    case "missing": item.remove("artifact_bytes"); break;
                    case "string-number": item.put("generation","1"); break;
                    case "bool-number": item.put("generation",Boolean.TRUE); break;
                    case "zero": item.put("generation",BigInteger.ZERO); break;
                    case "state": item.put("state","unknown"); break;
                    case "nullable-string": item.put("artifact_bytes","1"); break;
                    default: item.put("has_failure",BigInteger.ZERO);
                }
                rejects(ClientException.Kind.PROTOCOL, () -> RetentionCodec.metadata(item));
            });
        }
        for (String field : new String[] {"artifact_bytes","activated_at","retired_at","reclaimed_at"}) {
            check("nullable-max-" + field, () -> {
                Map<String, Object> item = copy(fixture.get("metadata")); item.put(field,RetentionCodec.U64_MAX);
                RetentionCodec.metadata(item);
            });
        }
        for (String field : new String[] {"catalog_revision","runtime_phase","runtime_generation","runtime_has_error"}) {
            check("health-types-" + field, () -> {
                Map<String, Object> item = copy(fixture.get("health")); item.put(field,"unknown");
                rejects(ClientException.Kind.PROTOCOL, () -> RetentionCodec.health(item));
            });
        }
    }
    private static void cursorRejections() throws Exception {
        final RetentionGenerationsRequest request = RetentionGenerationsRequest.defaults().withState(RetentionLifecycleState.RETIRED);
        RetentionGenerationsResponse first = RetentionCodec.page(fixture.get("empty_filtered_page"),request);
        check("empty-filtered-page-token-roundtrip", () -> {
            equal(Integer.valueOf(0), Integer.valueOf(first.rows().size()));
            equal(Integer.valueOf(1), Integer.valueOf(first.examined()));
            Endpoint.retentionGenerations(request.withContinuation(first.continuation()));
            RetentionCodec.page(exact("{\"rows\":[],\"revision\":18446744073709551615,\"examined\":0,\"continuation\":null}"),
                    request.withContinuation(first.continuation()));
        });
        String[] names = {"unknown","examined-string","zero-work","work-high","rows-null","cursor-string",
                "version","zero-after","revision","filter","epoch-short","auth-short","epoch-bool","auth-high","cursor-extra",
                "unordered","row-filter","row-null","revision-string","after-behind-last","rows-over-limit","examined-below-rows"};
        for (String name : names) {
            check("page-" + name, () -> {
                Map<String, Object> page = copy(fixture.get("empty_filtered_page"));
                Map<String, Object> cursor = map(page.get("continuation"));
                switch (name) {
                    case "unknown": page.put("extra", null); break;
                    case "examined-string": page.put("examined","1"); break;
                    case "zero-work": page.put("examined",BigInteger.ZERO); break;
                    case "work-high": page.put("examined",BigInteger.valueOf(257)); break;
                    case "rows-null": page.put("rows", null); break;
                    case "cursor-string": page.put("continuation","{}"); break;
                    case "version": cursor.put("version",BigInteger.valueOf(2)); break;
                    case "zero-after": cursor.put("after_generation",BigInteger.ZERO); break;
                    case "revision": cursor.put("revision",BigInteger.ONE); break;
                    case "filter": cursor.put("state","active"); break;
                    case "epoch-short": cursor.put("catalog_epoch",new ArrayList<Object>()); break;
                    case "auth-short": cursor.put("authentication",new ArrayList<Object>()); break;
                    case "epoch-bool":
                        List<Object> epochBytes = new ArrayList<Object>((List<?>) cursor.get("catalog_epoch"));
                        epochBytes.set(0,Boolean.TRUE);cursor.put("catalog_epoch",epochBytes);break;
                    case "auth-high":
                        List<Object> bytes = new ArrayList<Object>((List<?>) cursor.get("authentication"));
                        bytes.set(0,BigInteger.valueOf(256)); cursor.put("authentication",bytes); break;
                    case "cursor-extra": cursor.put("extra",null); break;
                    case "unordered":
                        Map<String, Object> row = copy(fixture.get("metadata"));
                        row.put("state","retired"); row.put("generation",BigInteger.ONE);
                        page.put("rows",Arrays.asList(row,row)); page.put("examined",BigInteger.valueOf(2)); break;
                    case "row-null": page.put("rows",Arrays.asList((Object) null));break;
                    case "revision-string": page.put("revision","1");break;
                    case "after-behind-last":
                        Map<String,Object> last=copy(fixture.get("metadata"));last.put("state","retired");last.put("generation",BigInteger.valueOf(8));
                        page.put("rows",Arrays.asList(last));break;
                    case "rows-over-limit":
                    case "examined-below-rows":
                        List<Object> rows=new ArrayList<Object>();
                        int count="rows-over-limit".equals(name)?65:2;
                        for(int id=1;id<=count;id++){
                            Map<String,Object> element=copy(fixture.get("metadata"));element.put("state","retired");element.put("generation",BigInteger.valueOf(id));rows.add(element);
                        }
                        page.put("rows",rows);
                        if(count==65){page.put("examined",BigInteger.valueOf(65));page.put("continuation",null);}
                        break;
                    default: page.put("rows",Arrays.asList(fixture.get("metadata")));
                }
                rejects(ClientException.Kind.PROTOCOL, () -> RetentionCodec.page(page,request));
            });
        }
        final RetentionGenerationsRequest next = request.withContinuation(first.continuation());
        for (String name : new String[] {"no-advance","epoch-change","terminal-revision"}) {
            check("next-" + name, () -> {
                Map<String, Object> page = copy(fixture.get("empty_filtered_page"));
                Map<String, Object> cursor = map(page.get("continuation"));
                if ("epoch-change".equals(name)) {
                    cursor.put("after_generation",BigInteger.valueOf(8));
                    cursor.put("catalog_epoch",Arrays.asList(BigInteger.valueOf(3),BigInteger.ONE,BigInteger.ONE,BigInteger.ONE,
                            BigInteger.ONE,BigInteger.ONE,BigInteger.ONE,BigInteger.ONE,BigInteger.ONE,BigInteger.ONE,
                            BigInteger.ONE,BigInteger.ONE,BigInteger.ONE,BigInteger.ONE,BigInteger.ONE,BigInteger.ONE));
                }
                if ("terminal-revision".equals(name)) { page.put("continuation",null);page.put("revision",BigInteger.ONE); }
                rejects(ClientException.Kind.PROTOCOL, () -> RetentionCodec.page(page,next));
            });
        }
        check("request-token-filter", () -> rejects(ClientException.Kind.INVALID_REQUEST,
                () -> Endpoint.retentionGenerations(next.withState(RetentionLifecycleState.ACTIVE))));
    }
    private static void maximumPage() throws Exception {
        List<Object> rows = new ArrayList<Object>();
        for (int index = 1; index <= 256; index++) {
            Map<String, Object> row = copy(fixture.get("metadata"));row.put("generation",BigInteger.valueOf(index));rows.add(row);
        }
        Map<String, Object> page = new LinkedHashMap<String, Object>();
        page.put("rows",rows);page.put("revision",RetentionCodec.U64_MAX);page.put("examined",BigInteger.valueOf(4096));page.put("continuation",null);
        String body = json(page);
        body += repeat(" ",131072-body.getBytes(StandardCharsets.UTF_8).length);
        RetentionGenerationsResponse response = RetentionCodec.page(exact(body),
                RetentionGenerationsRequest.defaults().withLimit(256).withMaximumExamined(4096).withMaximumOutputBytes(131072));
        equal(Integer.valueOf(256), Integer.valueOf(response.rows().size()));
        equal(Integer.valueOf(4096), Integer.valueOf(response.examined()));
        try { response.rows().clear(); } catch (UnsupportedOperationException expected) { return; }
        throw new AssertionError("mutable rows");
    }
    private static final class Server implements AutoCloseable {
        private final HttpServer server;
        private final AtomicInteger calls = new AtomicInteger();
        private volatile byte[] payload = json(fixture.get("health")).getBytes(StandardCharsets.UTF_8);
        private volatile int status = 200;
        private volatile boolean declared;
        private volatile boolean drip;
        private volatile String path;
        private volatile boolean requestValid;
        Server() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
            server.createContext("/", this::respond);server.start();
        }
        private void respond(HttpExchange exchange) throws IOException {
            calls.incrementAndGet();path=exchange.getRequestURI().toASCIIString();
            requestValid = "GET".equals(exchange.getRequestMethod())
                    && "Bearer contract-token".equals(exchange.getRequestHeaders().getFirst("Authorization"))
                    && exchange.getRequestBody().read() == -1;
            exchange.getResponseHeaders().set(CogniviumClient.PROTOCOL_VERSION_HEADER,"1");
            exchange.getResponseHeaders().set("Content-Type","application/json");
            byte[] body = payload;
            exchange.sendResponseHeaders(status, declared ? body.length : 0);
            try (OutputStream output = exchange.getResponseBody()) {
                if (drip) {
                    for (byte value : body) {
                        output.write(value);output.flush();
                        try { Thread.sleep(20); } catch (InterruptedException error) { Thread.currentThread().interrupt();return; }
                    }
                } else { output.write(body); }
            } finally { exchange.close(); }
        }
        CogniviumClient client(int cap) throws ClientException {
            ClientConfig.Builder config = ClientConfig.builder("http://127.0.0.1:" + server.getAddress().getPort(),"contract-token")
                    .allowInsecureLoopback(true);
            if (cap > 0) { config.maxResponseBytes(cap); }
            return new CogniviumClient(config.build());
        }
        public void close() { server.stop(0); }
    }
    @SuppressWarnings("try") // Explicit early close is the behavior under test.
    private static void typedHttp() throws Exception {
        try (Server server = new Server(); CogniviumClient client = server.client(0)) {
            equal(RetentionCodec.U64_MAX, client.retentionHealth(null).catalogRevision());
            equal("/v1/retention/health?deadline_ms=1000",server.path);
            server.payload=json(fixture.get("metadata")).getBytes(StandardCharsets.UTF_8);
            equal(RetentionCodec.U64_MAX, client.retentionGeneration("18446744073709551615",null).generation());
            rejects(ClientException.Kind.PROTOCOL, () -> client.retentionGeneration(BigInteger.ONE,null));
            server.payload=json(fixture.get("empty_filtered_page")).getBytes(StandardCharsets.UTF_8);
            RetentionGenerationsRequest request=RetentionGenerationsRequest.defaults().withState(RetentionLifecycleState.RETIRED);
            String cursor=client.retentionGenerations(request).continuation();
            equal(RetentionCodec.U64_MAX, exact(cursor).get("revision"));equal(Boolean.TRUE,Boolean.valueOf(server.requestValid));
            int calls=server.calls.get();
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.retentionHealth(null,RequestOptions.idempotent("no")));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.retentionHealth(null,RequestOptions.approved("approval-token")));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.retentionHealth(null,RequestOptions.defaults().withTimeoutMillis(30001)));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.execute(Endpoint.retentionHealth(null),"{}",RequestOptions.defaults()));
            equal(Integer.valueOf(calls),Integer.valueOf(server.calls.get()));
            server.status=409;server.payload=json(fixture.get("cursor_error")).getBytes(StandardCharsets.UTF_8);
            try { client.retentionHealth(null); throw new AssertionError("409 accepted"); } catch (ApiException error) {
                equal(Integer.valueOf(409),Integer.valueOf(error.getStatus()));equal("RETENTION_CATALOG_CURSOR",error.getCode());
                equal(Boolean.FALSE,Boolean.valueOf(error.isRetryable()));
            }
            equal(Integer.valueOf(calls+1),Integer.valueOf(server.calls.get()));
            client.close();
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.retentionHealth(null));
            equal(Integer.valueOf(calls+1),Integer.valueOf(server.calls.get()));
        }
    }
    private static void cap(boolean declared, int maximum) throws Exception {
        try (Server server = new Server(); CogniviumClient client = server.client(maximum)) {
            server.declared=declared;server.payload=repeat("x",10000).getBytes(StandardCharsets.UTF_8);
            rejects(ClientException.Kind.RESPONSE_TOO_LARGE, () -> client.retentionHealth(null));
            equal(Integer.valueOf(1),Integer.valueOf(server.calls.get()));
        }
    }
    private static void dripDeadline() throws Exception {
        try (Server server = new Server(); CogniviumClient client = server.client(0)) {
            server.drip=true;server.payload=repeat(" ",100).getBytes(StandardCharsets.UTF_8);
            long start=System.nanoTime();
            rejects(ClientException.Kind.TIMEOUT, () -> client.retentionHealth(null,RequestOptions.defaults().withTimeoutMillis(100)));
            if ((System.nanoTime()-start)/1000000L > 1000) { throw new AssertionError("total deadline not enforced"); }
            equal(Integer.valueOf(1),Integer.valueOf(server.calls.get()));
        }
    }
}
