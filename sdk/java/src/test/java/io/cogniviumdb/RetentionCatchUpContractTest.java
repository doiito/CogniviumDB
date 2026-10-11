package io.cogniviumdb;

import java.io.IOException;
import java.math.BigInteger;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.Map;
import static io.cogniviumdb.TransportTestSupport.*;
import static io.cogniviumdb.TransportSpiContractTest.reply;
import static io.cogniviumdb.RetentionTestJson.json;

public final class RetentionCatchUpContractTest {
    private static final BigInteger MAX = RetentionCodec.U64_MAX;
    private static final String TOKEN = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    private static Map<String,Object> fixture;
    private RetentionCatchUpContractTest() {}
    private static CogniviumClient client(HttpTransport transport) throws ClientException {
        return new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").build(),transport);
    }
    @SuppressWarnings("unchecked") private static Map<String,Object> map(Object value) { return (Map<String,Object>)value; }
    private static Map<String,Object> session() throws ClientException {
        return JsonObjectParser.parseExact(bytes(json(fixture.get("session_response"))));
    }
    private static String replyBody(int action) throws ClientException {
        if (action == 3 || action == 4) { return json(fixture.get("write_response")); }
        if (action == 6) { return json(fixture.get("cancel_response")); }
        if (action == 5) { Map<String,Object> proof = map(session().get("observation")); proof.put("state","active"); return json(proof); }
        return json(fixture.get("session_response"));
    }
    private static Object call(CogniviumClient client, int action, RequestOptions options) throws ClientException, ApiException {
        RetentionCatchUpSessionRequest request = new RetentionCatchUpSessionRequest(TOKEN);
        switch (action) {
            case 0: return client.catchUpRetentionGeneration(new RetentionCatchUpRequest(MAX),options);
            case 1: return client.retentionCatchUpStatus(request,options);
            case 2: return client.advanceRetentionCatchUpSession(request,options);
            case 3: return client.activateRetentionCatchUpSession(new RetentionCatchUpSessionSwitchRequest(TOKEN,null),options);
            case 4: return client.rollbackRetentionCatchUpSession(new RetentionCatchUpSessionSwitchRequest(TOKEN,BigInteger.ONE),options);
            case 5: return client.refreshRetentionCatchUpSession(request,options);
            case 6: return client.cancelRetentionCatchUpSession(request,options);
            default: throw new AssertionError("unknown action");
        }
    }
    private static RequestOptions options(int action) { return action == 3 || action == 4 ? RequestOptions.idempotent("stable-key") : RequestOptions.defaults(); }
    private static final class Recording extends TransportSpiContractTest.Stub {
        TransportRequest observed;
        @Override public TransportResponse exchange(TransportRequest request) throws IOException, ClientException {
            observed = request;
            return super.exchange(request);
        }
    }
    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 1) { throw new AssertionError("shared catch-up golden required"); }
        fixture = JsonObjectParser.parseExact(Files.readAllBytes(Paths.get(arguments[0])));
        RetentionCatchUpSurfaceTest.main(new String[0]);
        check("catch-up-default-delegation-and-exact-cap", () -> {
            Recording stub = new Recording();
            try (CogniviumClient client = client(stub)) {
                RetentionCatchUpSessionRequest session = new RetentionCatchUpSessionRequest(TOKEN);
                stub.result=reply(200,replyBody(0),null); client.catchUpRetentionGeneration(new RetentionCatchUpRequest(MAX));
                stub.result=reply(200,replyBody(1),null); client.retentionCatchUpStatus(session);
                stub.result=reply(200,replyBody(2),null); client.advanceRetentionCatchUpSession(session);
                stub.result=reply(200,replyBody(3),null); client.activateRetentionCatchUpSession(new RetentionCatchUpSessionSwitchRequest(TOKEN,null),"key");
                stub.result=reply(200,replyBody(4),null); client.rollbackRetentionCatchUpSession(new RetentionCatchUpSessionSwitchRequest(TOKEN,BigInteger.ONE),"key");
                stub.result=reply(200,replyBody(5),null); client.refreshRetentionCatchUpSession(session);
                String cancel=replyBody(6);stub.result=reply(200,cancel+repeat(" ",4096-cancel.length()),null);client.cancelRetentionCatchUpSession(session);
                equal(7,stub.calls.get());
            }
        });
        for (int action = 0; action < 7; action++) {
            final int current = action;
            check("catch-up-seven-golden-"+action, () -> golden(current));
            check("catch-up-zero-exchange-options-"+action, () -> invalidOptions(current));
            check("catch-up-caps-and-original-error-"+action, () -> caps(current));
            for (boolean timeout : new boolean[] {false,true}) {
                check("catch-up-unknown-one-exchange-"+action+"-"+timeout, () -> {
                    final int[] observedCalls = {0};
                    HttpTransport stub = new TransportSpiContractTest.Stub() {
                        @Override public TransportResponse exchange(TransportRequest request) throws IOException {
                            observedCalls[0]++;
                            if (timeout) { throw new SocketTimeoutException("uncertain"); }
                            throw new IOException("uncertain");
                        }
                    };
                    try (CogniviumClient client = client(stub)) {
                        rejects(timeout ? ClientException.Kind.TIMEOUT : ClientException.Kind.TRANSPORT, () -> call(client,current,options(current)));
                    }
                    equal(1,observedCalls[0]);
                });
            }
        }
        check("catch-up-immutable-models-redacted-session", () -> {
            RetentionCatchUpRequest original = new RetentionCatchUpRequest(MAX);
            RetentionCatchUpRequest changed = original.withLimits(original.limits().withMaximumCandidates(MAX));
            equal(BigInteger.valueOf(10000000),original.limits().maximumCandidates()); equal(MAX,changed.limits().maximumCandidates());
            RetentionCatchUpSessionResponse response = RetentionCatchUpCodec.response(bytes(replyBody(0)),null,original);
            for (Object value : new Object[] {new RetentionCatchUpSessionRequest(TOKEN),new RetentionCatchUpSessionSwitchRequest(TOKEN,null),response}) {
                if (value.toString().contains(TOKEN)) { throw new AssertionError("session diagnostic leak"); }
            }
            equal(MAX,response.observation().generation()); equal(MAX,response.observation().baseSeq());
            equal(MAX,response.observation().catalogRevision()); equal(MAX,response.observation().observedHead());
            equal(BigInteger.ONE,response.observation().checkedArtifacts()); equal(BigInteger.ZERO,response.observation().checkedDependencies());
            equal(BigInteger.ONE,response.observation().checkedPages()); equal(BigInteger.valueOf(128),response.observation().checkedBytes());
            equal(BigInteger.ZERO,response.observation().examinedCommits()); equal(BigInteger.ZERO,response.observation().appliedCommits());
            equal(BigInteger.ZERO,response.observation().appliedMutations()); equal(BigInteger.ONE,response.observation().examinedCandidates());
            equal(BigInteger.valueOf(128),response.observation().logicalIoBytes()); equal(BigInteger.valueOf(128),response.observation().deviceReadBytes());
            equal(BigInteger.ZERO,response.observation().deviceWriteBytes()); equal(BigInteger.ONE,response.observation().deviceMetadataOperations());
            equal(Boolean.TRUE,response.observation().fullArtifact()); equal(RetentionLifecycleState.READY,response.observation().state());
        });
        check("catch-up-invalid-target-session-cas-zero-exchange", () -> invalid());
        check("catch-up-complete-prepare-persistence", () -> persistence());
        proofs();
        check("catch-up-refresh-cancel-switch-proof", () -> {
            rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.refresh(bytes(json(session().get("observation")))));
            for (String body : new String[] {"{}","{\"released\":false}","{\"released\":1}","{\"released\":true,\"extra\":1}"}) {
                rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.cancel(bytes(body)));
            }
            rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.switched(bytes(replyBody(3)),new RetentionCatchUpSessionSwitchRequest(TOKEN,MAX)));
            rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.switched(bytes(repeat(" ",2049)),new RetentionCatchUpSessionSwitchRequest(TOKEN,null)));
        });
    }
    private static void golden(int action) throws Exception {
        Recording stub = new Recording(); stub.result = reply(200,replyBody(action),null);
        try (CogniviumClient client = client(stub)) {
            Object value = call(client,action,options(action).withTimeoutMillis(1000));
            equal(1,stub.calls.get()); equal("POST",stub.observed.method()); equal(4096,stub.observed.maxResponseBytes());
            equal("/v1/retention/catch-up"+new String[] {"","/status","/advance","/activate","/rollback","/refresh","/cancel"}[action],stub.observed.pathAndQuery());
            String name = action == 0 ? "prepare_request" : action == 3 ? "activate_request" : action == 4 ? "rollback_request" : "session_request";
            equal(fixture.get(name),JsonObjectParser.parseExact(stub.observed.body()));
            if (action == 3 || action == 4) { equal("stable-key",stub.observed.headers().get("Idempotency-Key")); }
            else if (stub.observed.headers().containsKey("Idempotency-Key")) { throw new AssertionError("unexpected replay key"); }
            if (stub.observed.headers().containsKey("X-Cognivium-Approval-Authorization")) { throw new AssertionError("unexpected approval"); }
            if (value instanceof RetentionCatchUpSessionResponse) { equal(TOKEN,((RetentionCatchUpSessionResponse)value).session()); }
            if (value instanceof RetentionWriteResponse) { equal(MAX,((RetentionWriteResponse)value).generation()); equal(MAX,((RetentionWriteResponse)value).commitSeq()); }
            if (value instanceof RetentionCatchUpResponse) { equal(RetentionLifecycleState.ACTIVE,((RetentionCatchUpResponse)value).state()); }
            if (value instanceof RetentionCatchUpCancelled) { equal(Boolean.TRUE,((RetentionCatchUpCancelled)value).released()); }
        }
    }
    private static void invalidOptions(int action) throws Exception {
        Recording stub = new Recording();
        try (CogniviumClient client = client(stub)) {
            for (RequestOptions options : new RequestOptions[] {null,RequestOptions.approved("approval-token"),
                    options(action).withTimeoutMillis(-1),options(action).withTimeoutMillis(30001),
                    action == 3 || action == 4 ? RequestOptions.idempotent(" private") : RequestOptions.idempotent("not-accepted")}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> call(client,action,options));
            }
            if (action == 3 || action == 4) { rejects(ClientException.Kind.INVALID_REQUEST, () -> call(client,action,RequestOptions.defaults())); }
        }
        equal(0,stub.calls.get());
    }
    private static void invalid() throws Exception {
        Recording stub = new Recording();
        try (CogniviumClient client = client(stub)) {
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.catchUpRetentionGeneration(null));
            for (BigInteger generation : new BigInteger[] {null,BigInteger.ZERO,BigInteger.valueOf(-1),MAX.add(BigInteger.ONE)}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.catchUpRetentionGeneration(new RetentionCatchUpRequest(generation)));
            }
            for (String value : new String[] {null,"0","01","18446744073709551616"}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> RetentionCatchUpRequest.forGeneration(value));
            }
            for (String token : new String[] {null,"",TOKEN.toUpperCase(),repeat("a",31),repeat("g",32),repeat("a",33)}) {
                RetentionCatchUpSessionRequest request = new RetentionCatchUpSessionRequest(token);
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.retentionCatchUpStatus(request));
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.advanceRetentionCatchUpSession(request));
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.refreshRetentionCatchUpSession(request));
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.cancelRetentionCatchUpSession(request));
            }
            for (BigInteger cas : new BigInteger[] {BigInteger.ZERO,BigInteger.valueOf(-1),MAX.add(BigInteger.ONE)}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.activateRetentionCatchUpSession(new RetentionCatchUpSessionSwitchRequest(TOKEN,cas),"key"));
            }
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.rollbackRetentionCatchUpSession(new RetentionCatchUpSessionSwitchRequest(TOKEN,null),"key"));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.activateRetentionCatchUpSession(null,"key"));
        }
        equal(0,stub.calls.get());
        for (RetentionSwitchLimits limits : new RetentionSwitchLimits[] {null,RetentionSwitchLimits.defaults().withDeadlineMillis(0),
                RetentionSwitchLimits.defaults().withDeadlineMillis(604800001),RetentionSwitchLimits.defaults().withMaximumTailCommits(0),
                RetentionSwitchLimits.defaults().withMaximumTailCommits(65),RetentionSwitchLimits.defaults().withMaximumCandidates(BigInteger.ZERO),
                RetentionSwitchLimits.defaults().withMaximumLogicalIoBytes(null),RetentionSwitchLimits.defaults().withMaximumDeviceIoBytes(MAX.add(BigInteger.ONE)),
                RetentionSwitchLimits.defaults().withMaximumMetadataOperations(BigInteger.valueOf(-1))}) {
            rejects(ClientException.Kind.INVALID_REQUEST, () -> RetentionCatchUpCodec.prepare(new RetentionCatchUpRequest(MAX).withLimits(limits)));
        }
    }
    private static void persistence() throws Exception {
        RetentionCatchUpRequest original = RetentionCatchUpRequest.forGeneration(MAX.toString()).withLimits(RetentionSwitchLimits.defaults().withMaximumCandidates(MAX));
        String body = original.toJson();
        equal(JsonObjectParser.parseExact(bytes(body)),JsonObjectParser.parseExact(bytes(RetentionCatchUpRequest.fromJson(body).toJson())));
        for (String bad : new String[] {"{}","null",repeat(" ",4097),body.replace("\"generation\":","\"extra\":1,\"generation\":"),
                body.replace("\"generation\":","\"generatio\\u006e\":1,\"generation\":"),body.replace("\"generation\":"+MAX,"\"generation\":1.0"),
                body.replace("\"maximum_candidates\":"+MAX,"\"maximum_candidates\":18446744073709551616"),body.replace("\"maximum_tail_commits\":64","\"maximum_tail_commits\":0")}) {
            rejects(ClientException.Kind.INVALID_REQUEST, () -> RetentionCatchUpRequest.fromJson(bad));
        }
    }
    private static void proofs() throws Exception {
        for (String field : map(session().get("observation")).keySet()) {
            Map<String,Object> item = session(); map(item.get("observation")).remove(field);
            check("catch-up-proof-missing-"+field, () -> rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.response(bytes(json(item)),null,null)));
            if (!"state".equals(field) && !"full_artifact".equals(field)) {
                for (Object value : new Object[] {null,Boolean.TRUE,"1",BigInteger.valueOf(-1),Double.valueOf(1.5)}) {
                    Map<String,Object> bad = session(); map(bad.get("observation")).put(field,value);
                    check("catch-up-proof-number-"+field+"-"+value, () -> rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.response(bytes(json(bad)),null,null)));
                }
            }
        }
        Object[][] invalid = {{"generation",BigInteger.ZERO},{"state","failed"},{"base_seq",BigInteger.ZERO},{"observed_head",BigInteger.ZERO},
            {"full_artifact",Boolean.FALSE},{"checked_artifacts",BigInteger.ZERO},{"device_write_bytes",BigInteger.ONE},
            {"examined_commits",BigInteger.ONE},{"applied_commits",BigInteger.ONE},{"applied_mutations",BigInteger.valueOf(2)},{"extra",Boolean.TRUE}};
        for (Object[] pair : invalid) {
            Map<String,Object> item = session(); map(item.get("observation")).put((String)pair[0],pair[1]);
            check("catch-up-proof-invalid-"+pair[0], () -> rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.response(bytes(json(item)),null,null)));
        }
        check("catch-up-session-closure-drift-and-raw-numbers", () -> {
            String body = replyBody(0);
            for (String bad : new String[] {"{\"session\":\""+TOKEN+"\","+body.substring(1),"{\"sessio\\u006e\":\""+TOKEN+"\","+body.substring(1),
                    body.replace("\"base_seq\":"+MAX,"\"base_seq\":18446744073709551616"),body.replace("\"base_seq\":"+MAX,"\"base_seq\":1e0"),repeat(" ",4097)}) {
                rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.response(bytes(bad),null,null));
            }
            rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.response(bytes(body),repeat("b",32),null));
            rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.response(bytes(body),null,new RetentionCatchUpRequest(BigInteger.ONE)));
            for (RetentionSwitchLimits limits : new RetentionSwitchLimits[] {RetentionSwitchLimits.defaults().withMaximumCandidates(BigInteger.ZERO),
                    RetentionSwitchLimits.defaults().withMaximumLogicalIoBytes(BigInteger.ZERO),RetentionSwitchLimits.defaults().withMaximumDeviceIoBytes(BigInteger.ZERO),
                    RetentionSwitchLimits.defaults().withMaximumMetadataOperations(BigInteger.ZERO)}) {
                rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.response(bytes(body),null,new RetentionCatchUpRequest(MAX).withLimits(limits)));
            }
        });
        check("catch-up-cumulative-not-tail-cap-and-overflow", () -> {
            Map<String,Object> item = session(), proof = map(item.get("observation"));
            proof.put("base_seq",BigInteger.ZERO); proof.put("observed_head",BigInteger.valueOf(500)); proof.put("examined_commits",BigInteger.valueOf(500)); proof.put("examined_candidates",BigInteger.valueOf(500));
            RetentionCatchUpCodec.response(bytes(json(item)),null,new RetentionCatchUpRequest(MAX).withLimits(RetentionSwitchLimits.defaults().withMaximumTailCommits(1)));
            proof.put("observed_head",MAX); proof.put("examined_commits",MAX); proof.put("examined_candidates",MAX); proof.put("applied_mutations",BigInteger.ONE);
            rejects(ClientException.Kind.PROTOCOL, () -> RetentionCatchUpCodec.response(bytes(json(item)),null,null));
        });
    }
    private static void caps(int action) throws Exception {
        for (int status : new int[] {200,409}) {
            Recording stub = new Recording(); stub.result = reply(status,repeat("x",4097),null);
            try (CogniviumClient client = client(stub)) { rejects(ClientException.Kind.RESPONSE_TOO_LARGE, () -> call(client,action,options(action))); }
            equal(1,stub.calls.get());
        }
        Recording stub = new Recording(); stub.result = reply(200,replyBody(action),null);
        try (CogniviumClient client = new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").maxResponseBytes(1).build(),stub)) {
            rejects(ClientException.Kind.RESPONSE_TOO_LARGE, () -> call(client,action,options(action)));
        }
        Recording unused = new Recording();
        try (CogniviumClient client = new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").maxRequestBytes(1).build(),unused)) {
            rejects(ClientException.Kind.REQUEST_TOO_LARGE, () -> call(client,action,options(action)));
        }
        equal(0,unused.calls.get());
        Recording error = new Recording(); error.result = reply(404,"{\"code\":\"RETENTION_UNKNOWN\",\"retryable\":false,\"message\":\"private-session\",\"trace_id\":\"catch-trace\"}",null);
        try (CogniviumClient client = client(error)) {
            try { call(client,action,options(action)); throw new AssertionError("missing API error"); }
            catch (ApiException failure) {
                equal(404,failure.getStatus()); equal("RETENTION_UNKNOWN",failure.getCode()); equal("catch-trace",failure.getTraceId());
                if (failure.toString().contains("private-session")) { throw new AssertionError("raw secret leaked"); }
            }
        }
        equal(1,error.calls.get());
    }
}
