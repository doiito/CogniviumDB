package io.cogniviumdb;

import java.io.IOException;
import java.math.BigInteger;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import static io.cogniviumdb.RetentionTestJson.json;
import static io.cogniviumdb.TransportTestSupport.*;
import static io.cogniviumdb.TransportSpiContractTest.reply;

/** New helpers through the real admission/response path, with one-attempt SPI observations. */
public final class RetentionSwitchContractTest {
    private static final BigInteger MAX = RetentionCodec.U64_MAX;
    private static Map<String, Object> fixture;
    private RetentionSwitchContractTest() {}
    private static RetentionSwitchRequest request() { return new RetentionSwitchRequest(MAX.subtract(BigInteger.ONE)); }
    private static CogniviumClient client(HttpTransport transport) throws ClientException {
        return new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").build(),transport);
    }
    private static RetentionWriteResponse call(CogniviumClient client, boolean rollback, BigInteger generation,
            RetentionSwitchRequest request, RequestOptions options) throws ClientException, ApiException {
        return rollback ? client.rollbackRetentionGeneration(generation,request,options) : client.activateRetentionGeneration(generation,request,options);
    }
    private static final class Recording extends TransportSpiContractTest.Stub {
        TransportRequest observed;
        @Override public TransportResponse exchange(TransportRequest request) throws IOException, ClientException {
            observed = request; return super.exchange(request);
        }
    }
    @SuppressWarnings("unchecked")
    private static Map<String, Object> map(Object value) { return (Map<String,Object>) value; }
    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 1) { throw new AssertionError("shared switch fixture required"); }
        fixture = JsonObjectParser.parseExact(Files.readAllBytes(Paths.get(arguments[0])));
        RetentionSwitchSurfaceTest.main(new String[0]);
        check("switch-immutable-models-and-null-first-activation", () -> {
            RetentionSwitchRequest first = new RetentionSwitchRequest(null);
            RetentionSwitchLimits original = first.limits();
            RetentionSwitchRequest changed = first.withLimits(original.withMaximumCandidates(MAX).withMaximumTailCommits(1));
            equal(BigInteger.valueOf(10000000),original.maximumCandidates()); equal(64,original.maximumTailCommits());
            equal(MAX,changed.limits().maximumCandidates()); equal(1,changed.limits().maximumTailCommits());
            Map<String,Object> wire = JsonObjectParser.parseExact(RetentionSwitchCodec.command(BigInteger.ONE,first,false));
            if (!wire.containsKey("expected_active") || wire.get("expected_active") != null) { throw new AssertionError("null CAS omitted"); }
            equal(fixture.get("defaults"),wire.get("limits"));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> RetentionSwitchCodec.command(BigInteger.ONE,first,true));
        });
        for (boolean rollback : new boolean[] {false,true}) {
            check("switch-wire-original-active-" + rollback, () -> golden(rollback));
            check("switch-zero-exchange-admission-" + rollback, () -> invalid(rollback));
            limits(rollback);
            receipts(rollback);
            check("switch-original-error-no-fake-progress-" + rollback, () -> originalError(rollback));
            for (boolean timeout : new boolean[] {false,true}) {
                check("switch-unknown-result-one-exchange-" + rollback + "-" + timeout, () -> {
                    final int[] count = {0};
                    HttpTransport transport = new TransportSpiContractTest.Stub() {
                        @Override public TransportResponse exchange(TransportRequest request) throws IOException {
                            count[0]++; equal("original",request.headers().get("Idempotency-Key"));
                            if (timeout) { throw new SocketTimeoutException("unknown result"); }
                            throw new IOException("unknown result");
                        }
                    };
                    CogniviumClient client = client(transport);
                    rejects(timeout ? ClientException.Kind.TIMEOUT : ClientException.Kind.TRANSPORT,
                            () -> call(client,rollback,MAX,request(),RequestOptions.idempotent("original")));
                    client.close();
                    rejects(ClientException.Kind.INVALID_REQUEST, () -> call(client,rollback,MAX,request(),RequestOptions.idempotent("original")));
                    equal(1,count[0]);
                });
            }
        }
    }
    private static void golden(boolean rollback) throws Exception {
        for (boolean stringTarget : new boolean[] {false,true}) {
            Recording stub = new Recording(); stub.result = reply(200,json(fixture.get("active")),null);
            RetentionWriteResponse receipt;
            try (CogniviumClient client = client(stub)) {
                if (stringTarget) {
                    receipt = rollback ? client.rollbackRetentionGeneration(MAX.toString(),request(),"original")
                            : client.activateRetentionGeneration(MAX.toString(),request(),"original");
                } else { receipt = call(client,rollback,MAX,request(),RequestOptions.idempotent("original").withTimeoutMillis(1000)); }
            }
            equal(MAX,receipt.generation()); equal(MAX,receipt.commitSeq()); equal(RetentionLifecycleState.ACTIVE,receipt.state());
            equal("original-switch-trace",receipt.traceId()); equal(Boolean.TRUE,receipt.idempotentReplay());
            equal(1,stub.calls.get()); equal("POST",stub.observed.method()); equal(4096,stub.observed.maxResponseBytes());
            equal("/v1/retention/generations/"+MAX+(rollback ? "/rollback" : "/activate"),stub.observed.pathAndQuery());
            equal("original",stub.observed.headers().get("Idempotency-Key"));
            Map<String,Object> body = JsonObjectParser.parseExact(stub.observed.body()); equal(2,body.size());
            equal(MAX.subtract(BigInteger.ONE),body.get("expected_active")); equal(fixture.get("defaults"),body.get("limits"));
            if (stub.observed.toString().contains("contract-token")) { throw new AssertionError("credential leak"); }
        }
        // The other two target/options overloads must reach the same admitted path.
        Recording stub = new Recording(); stub.result = reply(200,json(fixture.get("active")),null);
        try (CogniviumClient client = client(stub)) {
            if (rollback) { client.rollbackRetentionGeneration(MAX,request(),"original"); client.rollbackRetentionGeneration(MAX.toString(),request(),RequestOptions.idempotent("original")); }
            else { client.activateRetentionGeneration(MAX,request(),"original"); client.activateRetentionGeneration(MAX.toString(),request(),RequestOptions.idempotent("original")); }
        }
        equal(2,stub.calls.get());
    }
    private static void invalid(boolean rollback) throws Exception {
        Recording stub = new Recording();
        try (CogniviumClient client = client(stub)) {
            for (BigInteger value : new BigInteger[] {null,BigInteger.ZERO,BigInteger.valueOf(-1),MAX.add(BigInteger.ONE)}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> call(client,rollback,value,request(),RequestOptions.idempotent("key")));
                if (value != null) { rejects(ClientException.Kind.INVALID_REQUEST, () -> call(client,rollback,MAX,new RetentionSwitchRequest(value),RequestOptions.idempotent("key"))); }
            }
            rejects(ClientException.Kind.INVALID_REQUEST, () -> call(client,rollback,MAX,new RetentionSwitchRequest(MAX),RequestOptions.idempotent("key")));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> call(client,rollback,MAX,null,RequestOptions.idempotent("key")));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> call(client,rollback,MAX,request().withLimits(null),RequestOptions.idempotent("key")));
            for (String key : new String[] {null,""," key","key ","bad\n","密钥",repeat("x",513)}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> call(client,rollback,MAX,request(),RequestOptions.idempotent(key)));
            }
            for (RequestOptions options : new RequestOptions[] {null,RequestOptions.defaults(),RequestOptions.approved("approval"),
                    RequestOptions.idempotent("key").withTimeoutMillis(-1),RequestOptions.idempotent("key").withTimeoutMillis(30001)}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> call(client,rollback,MAX,request(),options));
            }
            for (String target : new String[] {null,"0","01","1/2","18446744073709551616"}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> {
                    if (rollback) { client.rollbackRetentionGeneration(target,request(),"key"); }
                    else { client.activateRetentionGeneration(target,request(),"key"); }
                });
            }
        }
        equal(0,stub.calls.get());
    }
    private static RetentionSwitchLimits resource(int field, BigInteger value) {
        RetentionSwitchLimits limits = RetentionSwitchLimits.defaults();
        switch (field) {
            case 0: return limits.withMaximumCandidates(value);
            case 1: return limits.withMaximumLogicalIoBytes(value);
            case 2: return limits.withMaximumDeviceIoBytes(value);
            case 3: return limits.withMaximumMetadataOperations(value);
            default: throw new AssertionError("unknown field");
        }
    }
    private static void limits(boolean rollback) throws Exception {
        for (int field = 0; field < 4; field++) {
            final int name = field;
            for (BigInteger value : new BigInteger[] {null,BigInteger.ZERO,BigInteger.valueOf(-1),MAX.add(BigInteger.ONE)}) {
                check("switch-resource-invalid-"+rollback+"-"+field+"-"+value,
                    () -> rejects(ClientException.Kind.INVALID_REQUEST, () -> RetentionSwitchCodec.command(MAX,request().withLimits(resource(name,value)),rollback)));
            }
            check("switch-resource-max-"+rollback+"-"+field, () -> RetentionSwitchCodec.command(MAX,request().withLimits(resource(name,MAX)),rollback));
        }
        for (int value : new int[] {-1,0,604800001}) {
            check("switch-deadline-invalid-"+rollback+"-"+value, () -> rejects(ClientException.Kind.INVALID_REQUEST,
                () -> RetentionSwitchCodec.command(MAX,request().withLimits(RetentionSwitchLimits.defaults().withDeadlineMillis(value)),rollback)));
        }
        for (int value : new int[] {-1,0,65}) {
            check("switch-tail-invalid-"+rollback+"-"+value, () -> rejects(ClientException.Kind.INVALID_REQUEST,
                () -> RetentionSwitchCodec.command(MAX,request().withLimits(RetentionSwitchLimits.defaults().withMaximumTailCommits(value)),rollback)));
        }
        check("switch-deadline-tail-both-boundaries-"+rollback, () -> {
            for (boolean high : new boolean[] {false,true}) { RetentionSwitchCodec.command(MAX,request().withLimits(
                RetentionSwitchLimits.defaults().withDeadlineMillis(high ? 604800000 : 1).withMaximumTailCommits(high ? 64 : 1)),rollback); }
        });
    }
    private static void receipts(boolean rollback) throws Exception {
        String original = json(fixture.get("active"));
        Object[][] replacements = {{"generation",BigInteger.ONE},{"commit_seq",BigInteger.ZERO},{"state","retired"},
            {"state","ready"},{"trace_id"," bad"},{"trace_id","\ud800"},{"trace_id",repeat("x",129)},
            {"idempotent_replay",BigInteger.ONE},{"extra",Boolean.TRUE}};
        for (int index = 0; index < replacements.length; index++) {
            Map<String,Object> item = new LinkedHashMap<String,Object>(map(fixture.get("active")));
            item.put((String) replacements[index][0],replacements[index][1]);
            check("switch-bad-receipt-"+rollback+"-"+index, () -> {
                Recording stub = new Recording(); stub.result = reply(200,json(item),null);
                try (CogniviumClient client = client(stub)) {
                    rejects(ClientException.Kind.PROTOCOL, () -> call(client,rollback,MAX,request(),RequestOptions.idempotent("key")));
                }
                equal(1,stub.calls.get());
            });
        }
        for (String value : new String[] {"1.0","-1","18446744073709551616","true","null","\"1\""}) {
            check("switch-receipt-commit-"+rollback+"-"+value, () -> rejects(ClientException.Kind.PROTOCOL,
                () -> RetentionWriteCodec.receipt(bytes(original.replace("\"commit_seq\":"+MAX,"\"commit_seq\":"+value)),RetentionLifecycleState.ACTIVE,MAX)));
        }
        for (String value : new String[] {"{\"generation\":1,"+original.substring(1),repeat(" ",2049)}) {
            check("switch-duplicate-or-success-cap-"+rollback+"-"+value.length(), () -> rejects(ClientException.Kind.PROTOCOL,
                () -> RetentionWriteCodec.receipt(bytes(value),RetentionLifecycleState.ACTIVE,MAX)));
        }
        for (int status : new int[] {200,409}) {
            check("switch-response-cap-"+rollback+"-"+status, () -> {
                Recording stub = new Recording(); stub.result = reply(status,repeat("x",4097),null);
                try (CogniviumClient client = client(stub)) { rejects(ClientException.Kind.RESPONSE_TOO_LARGE, () -> call(client,rollback,MAX,request(),RequestOptions.idempotent("key"))); }
            });
        }
        check("switch-smaller-request-response-caps-"+rollback, () -> {
            Recording stub = new Recording(); stub.result = reply(200,original,null);
            try (CogniviumClient small = new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").maxResponseBytes(32).build(),stub)) {
                rejects(ClientException.Kind.RESPONSE_TOO_LARGE, () -> call(small,rollback,MAX,request(),RequestOptions.idempotent("key")));
            }
            Recording unused = new Recording();
            try (CogniviumClient small = new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").maxRequestBytes(1).build(),unused)) {
                rejects(ClientException.Kind.REQUEST_TOO_LARGE, () -> call(small,rollback,MAX,request(),RequestOptions.idempotent("key")));
            }
            equal(0,unused.calls.get());
        });
    }
    private static void originalError(boolean rollback) throws Exception {
        Recording stub = new Recording(); String raw = json(fixture.get("error")); stub.result = reply(409,raw,null);
        try (CogniviumClient client = client(stub)) {
            try { call(client,rollback,MAX,request(),RequestOptions.idempotent("original")); throw new AssertionError("missing API error"); }
            catch (ApiException error) {
                equal(409,error.getStatus()); equal("RETENTION_SWITCH_CAS",error.getCode()); equal("switch-error-trace",error.getTraceId());
                equal(Boolean.FALSE,error.isRetryable()); equal("credential/path/private",error.getDetails().get("private"));
                if (!Arrays.equals(bytes(raw),error.getRawBody()) || error.retentionBuildProgress() != null || error.toString().contains("credential/path/private")) { throw new AssertionError("original error/progress changed"); }
            }
        }
        equal(1,stub.calls.get());
    }
}
