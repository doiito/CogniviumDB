package io.cogniviumdb;

import java.io.IOException;
import java.math.BigInteger;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import static io.cogniviumdb.RetentionTestJson.json;
import static io.cogniviumdb.TransportTestSupport.*;
import static io.cogniviumdb.TransportSpiContractTest.reply;

/** Exercises every public overload through the original single-exchange lifecycle. */
public final class RetentionScrubContractTest {
    private static final BigInteger MAX = RetentionCodec.U64_MAX;
    private static Map<String,Object> fixture;
    private RetentionScrubContractTest() {}
    private static final class Recording extends TransportSpiContractTest.Stub {
        TransportRequest observed;
        @Override public TransportResponse exchange(TransportRequest request) throws IOException, ClientException {
            observed = request; return super.exchange(request);
        }
    }
    private static CogniviumClient client(HttpTransport transport) throws ClientException {
        return new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").build(),transport);
    }
    @SuppressWarnings("unchecked")
    private static Map<String,Object> map(Object value) { return (Map<String,Object>) value; }
    private static RetentionScrubResponse proof(String body) throws ClientException {
        return RetentionScrubCodec.proof(bytes(body),MAX,RetentionInspectionLimits.defaults());
    }
    public static void main(String[] args) throws Exception {
        if (args.length != 1) { throw new AssertionError("shared scrub fixture required"); }
        fixture = JsonObjectParser.parseExact(Files.readAllBytes(Paths.get(args[0])));
        RetentionScrubSurfaceTest.main(new String[0]);
        check("scrub-six-overloads-fresh-defaults-full-u64", () -> golden());
        check("scrub-immutable-models", () -> {
            RetentionScrubRequest original = RetentionScrubRequest.defaults();
            RetentionScrubRequest changed = original.withLimits(original.limits().withMaximumCandidates(MAX));
            equal(BigInteger.valueOf(10000000),original.limits().maximumCandidates()); equal(MAX,changed.limits().maximumCandidates());
            equal(fixture.get("request"),JsonObjectParser.parseExact(RetentionScrubCodec.command(original)));
        });
        check("scrub-zero-exchange-admission", () -> invalid());
        limits();
        proofs();
        check("scrub-smaller-client-caps", () -> {
            Recording stub = new Recording(); stub.result = reply(200,json(fixture.get("response")),null);
            try (CogniviumClient small = new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").maxResponseBytes(32).build(),stub)) {
                rejects(ClientException.Kind.RESPONSE_TOO_LARGE, () -> small.scrubRetentionGeneration(MAX));
            }
            Recording unused = new Recording();
            try (CogniviumClient small = new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").maxRequestBytes(1).build(),unused)) {
                rejects(ClientException.Kind.REQUEST_TOO_LARGE, () -> small.scrubRetentionGeneration(MAX));
            }
            equal(0,unused.calls.get());
        });
        for (int status : new int[] {200,409}) {
            check("scrub-transport-cap-"+status, () -> {
                Recording stub = new Recording(); stub.result = reply(status,repeat("x",4097),null);
                try (CogniviumClient client = client(stub)) { rejects(ClientException.Kind.RESPONSE_TOO_LARGE, () -> client.scrubRetentionGeneration(MAX)); }
                equal(1,stub.calls.get());
            });
        }
        for (int status : new int[] {403,409,500,503}) {
            check("scrub-original-error-"+status, () -> originalError(status));
        }
        for (boolean timeout : new boolean[] {false,true}) {
            check("scrub-one-exchange-unknown-result-"+timeout, () -> {
                final int[] count = {0};
                HttpTransport stub = new TransportSpiContractTest.Stub() {
                    @Override public TransportResponse exchange(TransportRequest request) throws IOException {
                        count[0]++;
                        if (timeout) { throw new SocketTimeoutException("unknown result"); }
                        throw new IOException("unknown result");
                    }
                };
                CogniviumClient client = client(stub);
                rejects(timeout ? ClientException.Kind.TIMEOUT : ClientException.Kind.TRANSPORT, () -> client.scrubRetentionGeneration(MAX));
                client.close(); rejects(ClientException.Kind.INVALID_REQUEST, () -> client.scrubRetentionGeneration(MAX));
                equal(1,count[0]);
            });
        }
    }
    private static void golden() throws Exception {
        Recording stub = new Recording(); stub.result = reply(200,json(fixture.get("response")),null);
        try (CogniviumClient client = client(stub)) {
            RetentionScrubRequest defaults = RetentionScrubRequest.defaults();
            RetentionScrubResponse[] values = {client.scrubRetentionGeneration(MAX),client.scrubRetentionGeneration(MAX.toString()),
                client.scrubRetentionGeneration(MAX,defaults),client.scrubRetentionGeneration(MAX.toString(),defaults),
                client.scrubRetentionGeneration(MAX,null,RequestOptions.defaults().withTimeoutMillis(1000)),
                client.scrubRetentionGeneration(MAX.toString(),null,RequestOptions.defaults().withTimeoutMillis(1000))};
            for (RetentionScrubResponse value : values) {
                Map<String,Object> actual = new LinkedHashMap<String,Object>();
                actual.put("generation",value.generation()); actual.put("state",value.state().wireValue()); actual.put("base_seq",value.baseSeq());
                actual.put("catalog_revision",value.catalogRevision()); actual.put("scope",value.scope()); actual.put("full_artifact",value.fullArtifact());
                actual.put("checked_artifacts",value.checkedArtifacts()); actual.put("checked_dependencies",value.checkedDependencies());
                actual.put("checked_pages",value.checkedPages()); actual.put("checked_bytes",value.checkedBytes()); actual.put("examined_candidates",value.examinedCandidates());
                actual.put("logical_io_bytes",value.logicalIoBytes()); actual.put("device_read_bytes",value.deviceReadBytes());
                actual.put("device_write_bytes",value.deviceWriteBytes()); actual.put("device_metadata_operations",value.deviceMetadataOperations());
                equal(fixture.get("response"),actual);
            }
            equal(6,stub.calls.get()); equal("POST",stub.observed.method()); equal(4096,stub.observed.maxResponseBytes());
            equal("/v1/retention/generations/"+MAX+"/scrub",stub.observed.pathAndQuery());
            if (stub.observed.headers().containsKey("Idempotency-Key") || stub.observed.headers().containsKey("X-Approval-Token")) { throw new AssertionError("scrub replay/approval key"); }
            equal(fixture.get("request"),JsonObjectParser.parseExact(stub.observed.body()));
        }
    }
    private static void invalid() throws Exception {
        Recording stub = new Recording();
        try (CogniviumClient client = client(stub)) {
            for (BigInteger value : new BigInteger[] {null,BigInteger.ZERO,BigInteger.valueOf(-1),MAX.add(BigInteger.ONE)}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.scrubRetentionGeneration(value));
            }
            for (String value : new String[] {null,"0","01","1/2","18446744073709551616"}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.scrubRetentionGeneration(value));
            }
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.scrubRetentionGeneration(MAX,RetentionScrubRequest.defaults().withLimits(null)));
            for (RequestOptions options : new RequestOptions[] {null,RequestOptions.idempotent("key"),RequestOptions.approved("approval"),
                    RequestOptions.defaults().withTimeoutMillis(-1),RequestOptions.defaults().withTimeoutMillis(30001)}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.scrubRetentionGeneration(MAX,null,options));
            }
        }
        equal(0,stub.calls.get());
    }
    private static RetentionInspectionLimits resource(int field, BigInteger value) {
        RetentionInspectionLimits limits = RetentionInspectionLimits.defaults();
        switch (field) {
            case 0: return limits.withMaximumCandidates(value);
            case 1: return limits.withMaximumLogicalIoBytes(value);
            case 2: return limits.withMaximumDeviceIoBytes(value);
            case 3: return limits.withMaximumMetadataOperations(value);
            default: throw new AssertionError("unknown resource");
        }
    }
    private static void limits() throws Exception {
        for (int field=0;field<4;field++) {
            final int name=field;
            for (BigInteger value : new BigInteger[] {null,BigInteger.ZERO,BigInteger.valueOf(-1),MAX.add(BigInteger.ONE)}) {
                check("scrub-resource-invalid-"+field+"-"+value, () -> {
                    Recording stub = new Recording();
                    try (CogniviumClient client = client(stub)) {
                        rejects(ClientException.Kind.INVALID_REQUEST, () -> client.scrubRetentionGeneration(MAX,RetentionScrubRequest.defaults().withLimits(resource(name,value))));
                    }
                    equal(0,stub.calls.get());
                });
            }
            check("scrub-resource-max-"+field, () -> RetentionScrubCodec.command(RetentionScrubRequest.defaults().withLimits(resource(name,MAX))));
        }
        for (int value : new int[] {-1,0,604800001}) {
            check("scrub-deadline-invalid-"+value, () -> rejects(ClientException.Kind.INVALID_REQUEST,
                () -> RetentionScrubCodec.command(RetentionScrubRequest.defaults().withLimits(RetentionInspectionLimits.defaults().withDeadlineMillis(value)))));
        }
        check("scrub-deadline-both-boundaries", () -> {
            for (int value : new int[] {1,604800000}) { RetentionScrubCodec.command(RetentionScrubRequest.defaults().withLimits(RetentionInspectionLimits.defaults().withDeadlineMillis(value))); }
        });
    }
    private static void proofs() throws Exception {
        String original=json(fixture.get("response"));
        for (String field : new String[] {"generation","base_seq","catalog_revision","checked_artifacts","checked_dependencies","checked_pages","checked_bytes","examined_candidates","logical_io_bytes","device_read_bytes","device_write_bytes","device_metadata_operations"}) {
            for (Object value : new Object[] {null,Boolean.TRUE,"1",BigInteger.valueOf(-1),Double.valueOf(1.5)}) {
                Map<String,Object> item=new LinkedHashMap<String,Object>(map(fixture.get("response"))); item.put(field,value);
                check("scrub-number-type-"+field+"-"+value, () -> rejects(ClientException.Kind.PROTOCOL, () -> proof(json(item))));
            }
        }
        Object[][] bad={{"generation",BigInteger.ONE},{"state","building"},{"scope","whole_database"},{"full_artifact",Boolean.FALSE},
            {"checked_artifacts",BigInteger.ZERO},{"device_write_bytes",BigInteger.ONE},{"extra",Boolean.TRUE},
            {"examined_candidates",BigInteger.valueOf(10000001)},{"logical_io_bytes",BigInteger.valueOf(137438953473L)},
            {"device_read_bytes",BigInteger.valueOf(274877906945L)},{"device_metadata_operations",BigInteger.valueOf(1000001)}};
        for (int index=0;index<bad.length;index++) {
            Map<String,Object> item=new LinkedHashMap<String,Object>(map(fixture.get("response"))); item.put((String)bad[index][0],bad[index][1]);
            check("scrub-bad-proof-"+index, () -> rejects(ClientException.Kind.PROTOCOL, () -> proof(json(item))));
        }
        for (String field : map(fixture.get("response")).keySet()) {
            Map<String,Object> item=new LinkedHashMap<String,Object>(map(fixture.get("response"))); item.remove(field);
            check("scrub-missing-"+field, () -> rejects(ClientException.Kind.PROTOCOL, () -> proof(json(item))));
        }
        String[] malformed={"{\"generation\":1,"+original.substring(1),"{\"generatio\\u006e\":1,"+original.substring(1),
            original.replace("\"base_seq\":"+MAX,"\"base_seq\":18446744073709551616"),
            original.replace("\"base_seq\":"+MAX,"\"base_seq\":1e0"),repeat(" ",2049)};
        for (int index=0;index<malformed.length;index++) {
            final String body=malformed[index];
            check("scrub-malformed-"+index, () -> rejects(ClientException.Kind.PROTOCOL, () -> proof(body)));
        }
        check("scrub-valid-states-no-invented-cross-counter-relation", () -> {
            for (String state : new String[] {"ready","active","retired"}) {
                Map<String,Object> item=new LinkedHashMap<String,Object>(map(fixture.get("response")));
                item.put("state",state);item.put("checked_pages",BigInteger.ZERO);item.put("checked_bytes",MAX);
                equal(state,proof(json(item)).state().wireValue());
            }
        });
    }
    private static void originalError(int status) throws Exception {
        String raw="{\"code\":\"RETENTION_CORRUPT\",\"retryable\":false,\"message\":\"private/path/token\",\"trace_id\":\"scrub-trace\",\"details\":{\"private\":\"private/path/token\"}}";
        Recording stub=new Recording();stub.result=reply(status,raw,null);
        try (CogniviumClient client=client(stub)) {
            try {client.scrubRetentionGeneration(MAX);throw new AssertionError("missing API error");}
            catch (ApiException error) {
                equal(status,error.getStatus());equal("RETENTION_CORRUPT",error.getCode());equal("scrub-trace",error.getTraceId());
                equal(Boolean.FALSE,error.isRetryable());equal("private/path/token",error.getDetails().get("private"));
                if (!Arrays.equals(bytes(raw),error.getRawBody()) || error.toString().contains("private/path/token")) {throw new AssertionError("original safe diagnostic changed");}
            }
        }
        equal(1,stub.calls.get());
    }
}
