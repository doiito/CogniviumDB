package io.cogniviumdb;

import com.sun.net.httpserver.HttpServer;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.math.BigInteger;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Every executed boundary is named; no dependency on a third-party testing framework. */
public final class RetentionWriteContractTest {
    private static int passed;
    private static Map<String, Object> fixture;
    private static final BigInteger MAX = RetentionCodec.U64_MAX;
    private RetentionWriteContractTest() {}
    private interface Action { void run() throws Exception; }
    private static void check(String name, Action action) throws Exception {
        action.run(); passed++; System.out.println("PASS " + name);
    }
    private static void equal(Object expected, Object actual) {
        if (expected == null ? actual != null : !expected.equals(actual)) { throw new AssertionError("expected " + expected + ", got " + actual); }
    }
    private static void rejects(ClientException.Kind kind, Action action) throws Exception {
        try { action.run(); } catch (ClientException error) { equal(kind, error.getKind()); return; }
        throw new AssertionError("expected " + kind);
    }
    private static void invalid(Action action) throws Exception { rejects(ClientException.Kind.INVALID_REQUEST, action); }
    private static void protocol(Action action) throws Exception { rejects(ClientException.Kind.PROTOCOL, action); }
    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) { return (Map<String, Object>) value; }
    private static String repeat(String value, int count) {
        StringBuilder output = new StringBuilder(); for (int index = 0; index < count; index++) { output.append(value); } return output.toString();
    }
    private static String json(Object value) {
        if (value == null) { return "null"; }
        if (value instanceof String) {
            StringBuilder output = new StringBuilder("\"");
            for (char current : ((String) value).toCharArray()) {
                if (current == '"' || current == '\\') { output.append('\\').append(current); }
                else if (current < 32 || Character.isSurrogate(current)) { output.append(String.format("\\u%04x", Integer.valueOf(current))); }
                else { output.append(current); }
            }
            return output.append('"').toString();
        }
        if (value instanceof Map) {
            StringBuilder output = new StringBuilder("{");
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                if (output.length() > 1) { output.append(','); }
                output.append(json(entry.getKey())).append(':').append(json(entry.getValue()));
            }
            return output.append('}').toString();
        }
        if (value instanceof List) {
            StringBuilder output = new StringBuilder("["); for (Object entry : (List<?>) value) {
                if (output.length() > 1) { output.append(','); } output.append(json(entry));
            } return output.append(']').toString();
        }
        return value.toString();
    }
    private static byte[] bytes(Object value) { return json(value).getBytes(StandardCharsets.UTF_8); }
    private static Map<String, Object> copy(String field) { return new LinkedHashMap<String, Object>(map(fixture.get(field))); }
    private static ApiException error(String progress) {
        Map<String, String> details = new LinkedHashMap<String, String>();
        if (progress != null) { details.put("retention_build_progress_v1", progress); }
        return new ApiException(503, "IO_OPERATION_LIMIT", true, "message", "original-trace", details, new byte[] {1,2,3});
    }
    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 1) { throw new AssertionError("shared write fixture required"); }
        fixture = JsonObjectParser.parseExact(Files.readAllBytes(Paths.get(arguments[0])));
        RetentionWriteSurfaceTest.main(new String[0]);
        check("golden-fixed-endpoints-exact-original-receipts", RetentionWriteContractTest::golden);
        rawOptions(); limits(); receipts(); progress();
        check("immutable-models-and-redaction", RetentionWriteContractTest::immutable);
        check("actual-http-three-writes-local-refusals-and-progress", RetentionWriteContractTest::http);
        for (boolean declared : new boolean[] {false, true}) {
            check("response-cap-" + declared, () -> cap(declared, false, false));
        }
        check("smaller-configured-response-cap", () -> cap(false, true, false));
        check("success-specific-response-cap", () -> cap(false, false, true));
        System.out.println("RETENTION_WRITE_CASES=" + passed);
    }
    private static void golden() throws Exception {
        Endpoint[] endpoints = {Endpoint.retentionRegister(), Endpoint.retentionBuild(MAX), Endpoint.retentionFail(MAX)};
        RetentionLifecycleState[] states = {RetentionLifecycleState.BUILDING, RetentionLifecycleState.READY, RetentionLifecycleState.FAILED};
        List<?> expected = (List<?>) fixture.get("endpoints");
        for (int index = 0; index < endpoints.length; index++) {
            Endpoint endpoint = endpoints[index]; equal("POST", endpoint.method()); equal(map(expected.get(index)).get("path"), endpoint.pathAndQuery());
            equal(Endpoint.BodyPolicy.REQUIRED, endpoint.bodyPolicy()); equal(Boolean.TRUE, Boolean.valueOf(endpoint.requiresIdempotency()));
            equal(Boolean.FALSE, Boolean.valueOf(endpoint.requiresApproval())); equal(Integer.valueOf(4096), Integer.valueOf(endpoint.maxResponseBytes()));
            RetentionWriteResponse receipt = RetentionWriteCodec.receipt(bytes(fixture.get(states[index].wireValue())), states[index], index == 0 ? null : MAX);
            equal(MAX, receipt.generation()); equal(MAX, receipt.commitSeq()); equal(states[index], receipt.state()); equal("retention-write-trace", receipt.traceId());
            equal(Boolean.TRUE, Boolean.valueOf(receipt.idempotentReplay()));
        }
        Map<String, Object> defaults = JsonObjectParser.parseExact(RetentionWriteCodec.build(null));
        equal(Integer.valueOf(9), Integer.valueOf(defaults.size())); equal(BigInteger.valueOf(3600000), defaults.get("deadline_ms"));
        equal(BigInteger.valueOf(64L << 30), defaults.get("maximum_workspace_bytes"));
        equal(BigInteger.ZERO, JsonObjectParser.parseExact(RetentionWriteCodec.build(RetentionBuildRequest.defaults().withMaximumExternalScratchBytes(BigInteger.ZERO))).get("maximum_external_scratch_bytes"));
    }
    private static void rawOptions() throws Exception {
        String[] valid = {" {\"id\":18446744073709551615, \"id\":2,\"weight\":0.25} ", "{\"n\":1e99999}",
                "{\"x\":\"" + repeat("x",65528) + "\"}", "{\"x\":" + repeat("[",127) + "0" + repeat("]",127) + "}", "{\"x\":\"\\ud800\"}"};
        for (int index = 0; index < valid.length; index++) {
            String raw = valid[index];
            check("raw-original-json-" + index, () -> {
                byte[] encoded = RetentionWriteCodec.register(new RetentionRegisterRequest("retention.paged", raw));
                if (!new String(encoded,StandardCharsets.UTF_8).contains("\"options\":" + raw)) { throw new AssertionError("options rewritten"); }
            });
        }
        String[] invalid = {null,"", "[]", "{}{}", "{", "{\"x\":NaN}", "{\"x\":01}", "{\"x\":1.}", "{\"x\":1e}",
                "{\"x\":\"\\uＦＦＦＦ\"}", "{\"x\":\"\ud800\"}", "{\"x\":\"\\q\"}", "{\"x\":\"\n\"}", repeat("x",65537),
                "{\"x\":\"" + repeat("中",22000) + "\"}", "{\"x\":" + repeat("[",128) + "0" + repeat("]",128) + "}"};
        for (int index = 0; index < invalid.length; index++) {
            String raw = invalid[index]; check("raw-invalid-" + index, () -> invalid(() -> RetentionWriteCodec.register(new RetentionRegisterRequest("retention.paged",raw))));
        }
    }
    private static void limits() throws Exception {
        for (String suffix : new String[] {"WorkspaceBytes","ExternalScratchBytes","CombinedDeviceBytes","OperationMemoryBytes","Candidates","LogicalIoBytes","DeviceIoBytes","MetadataOperations"}) {
            check("limit-max-" + suffix, () -> {
                RetentionBuildRequest request = (RetentionBuildRequest) RetentionBuildRequest.class.getMethod("withMaximum" + suffix,BigInteger.class).invoke(RetentionBuildRequest.defaults(),MAX);
                RetentionWriteCodec.build(request);
            });
            for (BigInteger value : new BigInteger[] {null,BigInteger.valueOf(-1),BigInteger.ZERO,MAX.add(BigInteger.ONE)}) {
                if (BigInteger.ZERO.equals(value) && "ExternalScratchBytes".equals(suffix)) { continue; }
                check("limit-invalid-" + suffix + "-" + value, () -> {
                    RetentionBuildRequest request = (RetentionBuildRequest) RetentionBuildRequest.class.getMethod("withMaximum" + suffix,BigInteger.class).invoke(RetentionBuildRequest.defaults(),value);
                    invalid(() -> RetentionWriteCodec.build(request));
                });
            }
        }
        for (int value : new int[] {-1,0,604800001}) {
            check("build-deadline-" + value, () -> invalid(() -> RetentionWriteCodec.build(RetentionBuildRequest.defaults().withDeadlineMillis(value))));
        }
        for (int value : new int[] {-1,0,30001}) {
            check("register-deadline-" + value, () -> invalid(() -> RetentionWriteCodec.register(new RetentionRegisterRequest("retention.paged","{}").withDeadlineMillis(value))));
            check("fail-deadline-" + value, () -> invalid(() -> RetentionWriteCodec.fail(new RetentionFailRequest("BUILD_FAILED").withDeadlineMillis(value))));
        }
        for (int value : new int[] {1,604800000}) { RetentionWriteCodec.build(RetentionBuildRequest.defaults().withDeadlineMillis(value)); }
        for (String value : new String[] {null,"","../path","中文",repeat("x",129)}) {
            check("provider-" + value, () -> invalid(() -> RetentionWriteCodec.register(new RetentionRegisterRequest(value,"{}"))));
        }
        for (String value : new String[] {null,"","bad","1BAD","BAD\n",repeat("X",65)}) {
            check("failure-code-" + value, () -> invalid(() -> RetentionWriteCodec.fail(new RetentionFailRequest(value))));
        }
    }
    private static void receipts() throws Exception {
        String[] names = {"generation","commit_seq","state","trace_id","idempotent_replay","extra"};
        Object[] values = {BigInteger.ONE,BigInteger.ZERO,"failed"," bad",BigInteger.ONE,Boolean.TRUE};
        for (int index = 0; index < names.length; index++) {
            Map<String,Object> item = copy("ready"); item.put(names[index],values[index]);
            check("receipt-field-" + names[index], () -> protocol(() -> RetentionWriteCodec.receipt(bytes(item),RetentionLifecycleState.READY,MAX)));
        }
        for (String raw : new String[] {"0","-1","-0","1.0","1e0","18446744073709551616","true","null","\"1\""}) {
            String body = json(fixture.get("ready")).replace("\"commit_seq\":" + MAX,"\"commit_seq\":" + raw);
            check("receipt-commit-" + raw, () -> protocol(() -> RetentionWriteCodec.receipt(body.getBytes(StandardCharsets.UTF_8),RetentionLifecycleState.READY,MAX)));
        }
        for (String trace : new String[] {"",repeat("x",129),"bad\n","\ud800","trace\u0085","\u00a0trace"}) {
            Map<String,Object> item = copy("ready"); item.put("trace_id",trace);
            check("receipt-trace-" + passed, () -> protocol(() -> RetentionWriteCodec.receipt(bytes(item),RetentionLifecycleState.READY,MAX)));
        }
        String duplicate = "{\"commit_seq\":1," + json(fixture.get("ready")).substring(1);
        check("receipt-duplicate", () -> protocol(() -> RetentionWriteCodec.receipt(duplicate.getBytes(StandardCharsets.UTF_8),RetentionLifecycleState.READY,MAX)));
        String hex = json(fixture.get("ready")).replace("retention-write-trace","\\uＦＦＦＦ");
        check("receipt-invalid-hex", () -> protocol(() -> RetentionWriteCodec.receipt(hex.getBytes(StandardCharsets.UTF_8),RetentionLifecycleState.READY,MAX)));
        Map<String,Object> missing = copy("ready"); missing.remove("commit_seq");
        check("receipt-missing", () -> protocol(() -> RetentionWriteCodec.receipt(bytes(missing),RetentionLifecycleState.READY,MAX)));
    }
    private static void progress() throws Exception {
        check("progress-exact-max-and-original-error", () -> {
            ApiException failure = error(json(fixture.get("progress"))); RetentionBuildProgress observed = failure.retentionBuildProgress();
            equal(MAX,observed.recoveredPublicationBytes()); equal(MAX,observed.io().completedReadBytes()); equal(MAX,observed.remainingLogicalIoBytes());
            equal("IO_OPERATION_LIMIT",failure.getCode()); equal("original-trace",failure.getTraceId()); equal(Boolean.TRUE,Boolean.valueOf(failure.isRetryable()));
            if (!Arrays.equals(new byte[] {1,2,3},failure.getRawBody())) { throw new AssertionError("raw changed"); }
        });
        check("progress-missing", () -> equal(null,error(null).retentionBuildProgress()));
        for (String raw : new String[] {"", "{}",repeat("x",2049),json(fixture.get("progress")).replace("\"version\":1","\"version\":2"),
                json(fixture.get("progress")).replace("\"io\":{","\"io\":{\"extra\":0,"),
                json(fixture.get("progress")).replace("\"remaining_candidates\":0","\"remaining_candidates\":false")}) {
            check("progress-invalid-" + passed, () -> {
                ApiException failure = error(raw); protocol(failure::retentionBuildProgress);
                equal("IO_OPERATION_LIMIT",failure.getCode()); equal(raw,failure.getDetails().get("retention_build_progress_v1"));
            });
        }
    }
    private static void immutable() throws Exception {
        RetentionBuildRequest original = RetentionBuildRequest.defaults(); RetentionBuildRequest next = original.withMaximumCandidates(MAX);
        equal(BigInteger.valueOf(10000000),original.maximumCandidates()); equal(MAX,next.maximumCandidates());
        try { original.limits().put("maximum_candidates",MAX); throw new AssertionError("mutable map"); } catch (UnsupportedOperationException expected) { /* immutable */ }
        if (new RetentionRegisterRequest("retention.paged","secret-value").toString().contains("secret-value")) { throw new AssertionError("options leaked"); }
        for (Class<?> type : new Class<?>[] {RetentionRegisterRequest.class,RetentionBuildRequest.class,RetentionFailRequest.class,RetentionWriteResponse.class,RetentionBuildProgress.class,RetentionBuildIoProgress.class}) {
            for (java.lang.reflect.Field field : type.getDeclaredFields()) {
                if (!java.lang.reflect.Modifier.isFinal(field.getModifiers())) { throw new AssertionError("mutable " + field); }
            }
        }
    }
    private static void http() throws Exception {
        AtomicInteger calls = new AtomicInteger(); AtomicReference<String> path = new AtomicReference<String>();
        AtomicReference<String> body = new AtomicReference<String>(); AtomicReference<String> key = new AtomicReference<String>();
        AtomicReference<byte[]> reply = new AtomicReference<byte[]>(bytes(fixture.get("building"))); AtomicInteger status = new AtomicInteger(200);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        server.createContext("/", exchange -> {
            calls.incrementAndGet(); path.set(exchange.getRequestURI().toASCIIString()); key.set(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
            ByteArrayOutputStream input = new ByteArrayOutputStream(); byte[] buffer = new byte[8192]; int read;
            while ((read = exchange.getRequestBody().read(buffer)) != -1) { input.write(buffer,0,read); }
            body.set(new String(input.toByteArray(),StandardCharsets.UTF_8));
            exchange.getResponseHeaders().set("X-Cognivium-Protocol-Version","1"); exchange.getResponseHeaders().set("Content-Type","application/json");
            byte[] bytes = reply.get(); exchange.sendResponseHeaders(status.get(),bytes.length); exchange.getResponseBody().write(bytes); exchange.close();
        });
        server.start();
        String base = "http://127.0.0.1:" + server.getAddress().getPort();
        try (CogniviumClient client = new CogniviumClient(ClientConfig.builder(base,"contract-token").allowInsecureLoopback(true).build())) {
            String raw = " {\"id\":18446744073709551615,\"id\":2,\"weight\":0.25} ";
            equal(MAX,client.registerRetentionGeneration(new RetentionRegisterRequest("retention.paged",raw),"register-key").generation());
            equal("/v1/retention/generations",path.get()); equal("register-key",key.get());
            if (!body.get().contains("\"options\":" + raw)) { throw new AssertionError("HTTP options rewritten"); }
            reply.set(bytes(fixture.get("ready")));
            equal(MAX,client.buildRetentionGeneration(MAX.toString(),null,RequestOptions.idempotent("build-key").withTimeoutMillis(1000)).commitSeq());
            equal("/v1/retention/generations/" + MAX + "/build",path.get());
            reply.set(bytes(fixture.get("failed")));
            equal(RetentionLifecycleState.FAILED,client.failRetentionGeneration(MAX,new RetentionFailRequest("BUILD_FAILED"),"fail-key").state());
            equal(Integer.valueOf(3),Integer.valueOf(calls.get()));
            for (String value : new String[] {null,""," bad","bad ","bad\n","中文",repeat("x",513)}) { invalid(() -> client.buildRetentionGeneration(MAX,null,RequestOptions.idempotent(value))); }
            for (String value : new String[] {null,"0","01","-1","1.0","18446744073709551616",repeat("1",1000)}) { invalid(() -> client.buildRetentionGeneration(value,null,"key")); }
            invalid(() -> client.buildRetentionGeneration((BigInteger) null,null,"key"));
            invalid(() -> client.buildRetentionGeneration(BigInteger.ZERO,null,"key"));
            invalid(() -> client.failRetentionGeneration(BigInteger.ZERO,new RetentionFailRequest("BUILD_FAILED"),"key"));
            invalid(() -> client.registerRetentionGeneration(null,"key")); invalid(() -> client.failRetentionGeneration(MAX,null,"key"));
            invalid(() -> client.buildRetentionGeneration(MAX,null,(RequestOptions) null));
            invalid(() -> client.buildRetentionGeneration(MAX,null,RequestOptions.approved("approval-token")));
            invalid(() -> client.buildRetentionGeneration(MAX,null,RequestOptions.idempotent("key").withTimeoutMillis(30001)));
            invalid(() -> client.buildRetentionGeneration(MAX,null,RequestOptions.idempotent("key").withTimeoutMillis(-1)));
            equal(Integer.valueOf(3),Integer.valueOf(calls.get()));
            Map<String,Object> error = copy("build_error"); Map<String,Object> details = new LinkedHashMap<String,Object>(); details.put("retention_build_progress_v1",json(fixture.get("progress"))); error.put("details",details);
            reply.set(bytes(error)); status.set(503);
            try { client.buildRetentionGeneration(MAX,null,"bounded"); throw new AssertionError("missing upstream failure"); }
            catch (ApiException failure) { equal(MAX,failure.retentionBuildProgress().io().metadataOperations()); equal("build-error-trace",failure.getTraceId()); }
            equal(Integer.valueOf(4),Integer.valueOf(calls.get()));
            try (CogniviumClient small = new CogniviumClient(ClientConfig.builder(base,"contract-token").allowInsecureLoopback(true).maxRequestBytes(1).build())) {
                rejects(ClientException.Kind.REQUEST_TOO_LARGE,() -> small.buildRetentionGeneration(MAX,null,"key"));
            }
            equal(Integer.valueOf(4),Integer.valueOf(calls.get()));
        } finally { server.stop(0); }
        CogniviumClient closed = new CogniviumClient(ClientConfig.builder(base,"contract-token").allowInsecureLoopback(true).build()); closed.close();
        invalid(() -> closed.buildRetentionGeneration(MAX,null,"key"));
    }
    private static void cap(boolean declared, boolean smaller, boolean success) throws Exception {
        byte[] payload = success ? (repeat(" ",2050) + json(fixture.get("ready"))).getBytes(StandardCharsets.UTF_8) : new byte[10000];
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        server.createContext("/", exchange -> {
            while (exchange.getRequestBody().read() != -1) { /* body consumed */ }
            exchange.getResponseHeaders().set("X-Cognivium-Protocol-Version","1"); exchange.getResponseHeaders().set("Content-Type","application/json");
            exchange.sendResponseHeaders(200,declared ? payload.length : 0);
            try { exchange.getResponseBody().write(payload); } catch (IOException expected) { /* bounded client closed */ }
            finally { exchange.close(); }
        }); server.start();
        try (CogniviumClient client = new CogniviumClient(ClientConfig.builder("http://127.0.0.1:" + server.getAddress().getPort(),"contract-token")
                .allowInsecureLoopback(true).maxResponseBytes(smaller ? 64 : 16777216).build())) {
            rejects(success ? ClientException.Kind.PROTOCOL : ClientException.Kind.RESPONSE_TOO_LARGE,() -> client.buildRetentionGeneration(MAX,null,"key"));
        } finally { server.stop(0); }
    }
}
