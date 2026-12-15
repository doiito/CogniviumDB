package io.cogniviumdb;

import java.io.IOException;
import java.math.BigInteger;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import static io.cogniviumdb.RetentionTestJson.json;
import static io.cogniviumdb.TransportTestSupport.*;
import static io.cogniviumdb.TransportSpiContractTest.reply;

/** Exact numbers, normalized durable requests and all six public command overloads. */
public final class RetentionReclamationContractTest {
    private static final BigInteger MAX=RetentionCodec.U64_MAX;
    private static final List<BigInteger> SET=Arrays.asList(BigInteger.ONE,MAX);
    private static Map<String,Object> fixture;
    private RetentionReclamationContractTest() {}
    private static final class Recording extends TransportSpiContractTest.Stub {
        TransportRequest observed;
        @Override public TransportResponse exchange(TransportRequest request) throws IOException,ClientException {
            observed=request;return super.exchange(request);
        }
    }
    private static CogniviumClient client(HttpTransport transport) throws ClientException {
        return new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").build(),transport);
    }
    @SuppressWarnings("unchecked")
    private static Map<String,Object> map(Object value) { return (Map<String,Object>)value; }
    @SuppressWarnings("unchecked")
    private static List<Object> list(Object value) { return (List<Object>)value; }
    private static Map<String,Object> copy(Object value) throws ClientException { return JsonObjectParser.parseExact(bytes(json(value))); }
    private static RetentionReclamationPlanRequest plan() { return new RetentionReclamationPlanRequest(RetentionTerminalKind.RECLAIM_RETIRED); }
    private static RetentionTerminalHttpResponse terminal(Object value) throws ClientException {
        return RetentionTerminalCodec.response(bytes(json(value)),RetentionTerminalKind.RECLAIM_RETIRED,SET);
    }
    private static RetentionReclamationPlanResponse page(Object value,RetentionReclamationPlanRequest request) throws ClientException {
        return RetentionReclamationPlanCodec.page(bytes(json(value)),request);
    }
    public static void main(String[] args) throws Exception {
        if(args.length!=1) { throw new AssertionError("shared reclamation fixture required"); }
        fixture=JsonObjectParser.parseExact(Files.readAllBytes(Paths.get(args[0])));
        RetentionReclamationSurfaceTest.main(new String[0]);
        check("reclamation-six-overloads-full-u64", () -> golden());
        check("reclamation-defensive-copy-immutable-models", () -> immutable());
        check("reclamation-complete-request-persistence", () -> persistence());
        check("reclamation-zero-exchange-admission", () -> invalid());
        closed();
        check("reclamation-frozen-pagination", () -> pagination());
        check("reclamation-lifecycle-grace", () -> lifecycle());
        caps();
        errors();
    }
    private static void golden() throws Exception {
        Recording stub=new Recording();stub.result=reply(200,json(fixture.get("plan_response")),null);
        try(CogniviumClient client=client(stub)) {
            for(RetentionReclamationPlanResponse response:new RetentionReclamationPlanResponse[]{client.planRetentionReclamation(plan()),client.planRetentionReclamation(plan(),RequestOptions.defaults().withTimeoutMillis(1000))}) {
                equal(MAX,response.revision());equal(MAX,response.observedHead());equal(2,response.examined());equal(2,response.rows().size());
                equal(MAX,response.rows().get(0).artifactBytes());equal(RetentionReclamationDisposition.ELIGIBLE,response.rows().get(0).disposition());
                if(response.continuation()!=null) { throw new AssertionError("unexpected continuation"); }
            }
            equal("POST",stub.observed.method());equal("/v1/retention/reclamation-plan",stub.observed.pathAndQuery());equal(32768,stub.observed.maxResponseBytes());
            equal(fixture.get("plan_request"),JsonObjectParser.parseExact(stub.observed.body()));
            if(stub.observed.headers().containsKey("Idempotency-Key")) { throw new AssertionError("planner got key"); }
            for(boolean reclaim:new boolean[]{true,false}) {
                String name=reclaim?"reclaim":"discard";
                stub.result=reply(200,json(fixture.get(name+"_response")),null);
                RetentionReclaimRequest request=new RetentionReclaimRequest(SET,MAX);
                RetentionDiscardFailedRequest failed=new RetentionDiscardFailedRequest(SET,MAX);
                RetentionTerminalHttpResponse first=reclaim?client.reclaimRetentionGenerations(request,"stable-key"):client.discardFailedRetentionGenerations(failed,"stable-key");
                RetentionTerminalHttpResponse second=reclaim?client.reclaimRetentionGenerations(request,RequestOptions.idempotent("stable-key").withTimeoutMillis(1000)):client.discardFailedRetentionGenerations(failed,RequestOptions.idempotent("stable-key").withTimeoutMillis(1000));
                for(RetentionTerminalHttpResponse response:new RetentionTerminalHttpResponse[]{first,second}) {
                    equal(SET,response.receipt().generations());equal(MAX,response.receipt().commitSeq());equal("original-terminal-trace",response.receipt().traceId());
                    equal(false,response.receipt().idempotentReplay());equal(MAX,response.physicalProgress().quarantinedBytes());
                }
                equal("POST",stub.observed.method());equal("/v1/retention/"+(reclaim?"reclaim":"discard-failed"),stub.observed.pathAndQuery());
                equal(8192,stub.observed.maxResponseBytes());equal("stable-key",stub.observed.headers().get("Idempotency-Key"));
                Map<String,Object> expected=copy(fixture.get(name+"_request"));expected.put("limits",map(fixture.get("plan_request")).get("limits"));
                equal(expected,JsonObjectParser.parseExact(stub.observed.body()));
            }
            equal(6,stub.calls.get());
        }
    }
    private static void immutable() throws Exception {
        List<BigInteger> caller=new ArrayList<BigInteger>(SET);
        RetentionReclaimRequest original=new RetentionReclaimRequest(caller,MAX);
        RetentionDiscardFailedRequest failed=new RetentionDiscardFailedRequest(caller,MAX);
        caller.set(0,BigInteger.TEN);equal(SET,original.generations());equal(SET,failed.generations());
        try { original.generations().set(0,BigInteger.TEN);throw new AssertionError("mutable request"); }catch(UnsupportedOperationException expected) { }
        RetentionReclaimRequest changed=original.withMinimumRetiredCommits(MAX).withLimits(original.limits().withMaximumCandidates(MAX));
        equal(BigInteger.ONE,original.minimumRetiredCommits());equal(MAX,changed.minimumRetiredCommits());
        equal(BigInteger.valueOf(10000000),original.limits().maximumCandidates());
        RetentionReclamationPlanResponse response=page(fixture.get("plan_response"),plan());
        try { response.rows().clear();throw new AssertionError("mutable page"); }catch(UnsupportedOperationException expected) { }
        try { terminal(fixture.get("reclaim_response")).receipt().generations().clear();throw new AssertionError("mutable receipt"); }catch(UnsupportedOperationException expected) { }
    }
    private static void persistence() throws Exception {
        RetentionReclaimRequest request=new RetentionReclaimRequest(SET,MAX).withMinimumRetiredCommits(MAX).withLimits(RetentionInspectionLimits.defaults().withMaximumCandidates(MAX));
        String reclaim=request.toJson(),discard=new RetentionDiscardFailedRequest(SET,MAX).toJson();
        equal(reclaim,RetentionReclaimRequest.fromJson(reclaim).toJson());equal(discard,RetentionDiscardFailedRequest.fromJson(discard).toJson());
        for(boolean retired:new boolean[]{true,false}) {
            String text=retired?reclaim:discard;
            List<String> bad=new ArrayList<String>(Arrays.asList("{}","null",repeat(" ",8193),"{\"generations\":[1],"+text.substring(1),
                "{\"generatio\\u006es\":[1],"+text.substring(1),text.replace("\"expected_catalog_revision\":"+MAX,"\"expected_catalog_revision\":1.0"),
                text.replace(MAX.toString(),"18446744073709551616"),text.replace("\"deadline_ms\":30000","\"deadline_ms\":604800001"),
                text.replace("\"limits\":","\"extra\":1,\"limits\":")));
            Map<String,Object> original=JsonObjectParser.parseExact(bytes(text));
            for(String field:original.keySet()) { Map<String,Object> missing=copy(original);missing.remove(field);bad.add(json(missing)); }
            for(String value:bad) { rejects(ClientException.Kind.INVALID_REQUEST, () -> {
                if(retired) { RetentionReclaimRequest.fromJson(value); }else { RetentionDiscardFailedRequest.fromJson(value); }
            }); }
        }
        rejects(ClientException.Kind.INVALID_REQUEST, () -> request.withMinimumRetiredCommits(null).toJson());
    }
    private static void invalid() throws Exception {
        Recording stub=new Recording();
        try(CogniviumClient client=client(stub)) {
            for(List<BigInteger> set:Arrays.asList(Collections.<BigInteger>emptyList(),Arrays.asList(BigInteger.ZERO),Arrays.asList(MAX,BigInteger.ONE),Arrays.asList(BigInteger.ONE,BigInteger.ONE),Collections.nCopies(257,BigInteger.ONE))) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> new RetentionReclaimRequest(set,MAX));
                rejects(ClientException.Kind.INVALID_REQUEST, () -> new RetentionDiscardFailedRequest(set,MAX));
            }
            for(BigInteger revision:new BigInteger[]{null,BigInteger.ZERO,BigInteger.valueOf(-1),MAX.add(BigInteger.ONE)}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> new RetentionReclaimRequest(SET,revision));
            }
            RetentionReclaimRequest request=new RetentionReclaimRequest(SET,MAX);
            RetentionDiscardFailedRequest failed=new RetentionDiscardFailedRequest(SET,MAX);
            for(RequestOptions options:new RequestOptions[]{null,RequestOptions.defaults(),RequestOptions.idempotent(" bad"),RequestOptions.idempotent("x\ny"),RequestOptions.idempotent(repeat("x",513)),RequestOptions.idempotent("key").withTimeoutMillis(-1),RequestOptions.idempotent("key").withTimeoutMillis(30001)}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.reclaimRetentionGenerations(request,options));
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.discardFailedRetentionGenerations(failed,options));
            }
            for(RetentionReclamationPlanRequest value:new RetentionReclamationPlanRequest[]{null,new RetentionReclamationPlanRequest(null),plan().withLimit(0),plan().withLimit(257),plan().withMaximumExamined(0),plan().withMaximumExamined(4097),plan().withMaximumOutputBytes(4095),plan().withMaximumOutputBytes(131073),plan().withContinuation(""),plan().withContinuation("{}"),plan().withLimits(null),plan().withMinimumRetiredCommits(BigInteger.ZERO),new RetentionReclamationPlanRequest(RetentionTerminalKind.DISCARD_FAILED).withMinimumRetiredCommits(BigInteger.TEN)}) {
                rejects(ClientException.Kind.INVALID_REQUEST, () -> client.planRetentionReclamation(value));
            }
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.planRetentionReclamation(plan(),RequestOptions.idempotent("key")));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.planRetentionReclamation(plan(),RequestOptions.approved("approval")));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.reclaimRetentionGenerations(request.withMinimumRetiredCommits(null),"key"));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.reclaimRetentionGenerations(request.withLimits(null),"key"));
            rejects(ClientException.Kind.INVALID_REQUEST, () -> client.discardFailedRetentionGenerations(failed.withLimits(null),"key"));
        }
        equal(0,stub.calls.get());
    }
    private static void closed() throws Exception {
        for(String field:map(fixture.get("plan_response")).keySet()) {
            check("reclamation-plan-missing-"+field, () -> { Map<String,Object> item=copy(fixture.get("plan_response"));item.remove(field);rejects(ClientException.Kind.PROTOCOL, () -> page(item,plan())); });
        }
        for(String field:map(map(fixture.get("reclaim_response")).get("receipt")).keySet()) {
            check("reclamation-receipt-missing-"+field, () -> { Map<String,Object> item=copy(fixture.get("reclaim_response"));map(item.get("receipt")).remove(field);rejects(ClientException.Kind.PROTOCOL, () -> terminal(item)); });
        }
        for(String field:new String[]{"quarantined","quarantined_bytes","physical_pending"}) {
            for(Object value:new Object[]{null,Boolean.TRUE,"1",BigInteger.valueOf(-1),Double.valueOf(1.5),MAX}) {
                if(field.equals("quarantined_bytes") && MAX.equals(value)) { continue; }
                check("reclamation-progress-"+field+"-"+value, () -> { Map<String,Object> item=copy(fixture.get("reclaim_response"));map(item.get("physical_progress")).put(field,value);rejects(ClientException.Kind.PROTOCOL, () -> terminal(item)); });
            }
        }
        for(Object[] bad:new Object[][]{{"operation","discard_failed"},{"generations",Arrays.asList(BigInteger.ONE,BigInteger.TEN)},{"state","retired"},{"commit_seq",BigInteger.ZERO},{"trace_id"," bad"},{"trace_id","a\nb"},{"idempotent_replay",Boolean.TRUE},{"extra",Boolean.TRUE}}) {
            check("reclamation-bad-receipt-"+bad[0]+"-"+bad[1], () -> {Map<String,Object> item=copy(fixture.get("reclaim_response"));map(item.get("receipt")).put((String)bad[0],bad[1]);rejects(ClientException.Kind.PROTOCOL, () -> terminal(item));});
        }
        check("reclamation-original-replay-null-progress", () -> {
            Map<String,Object> item=copy(fixture.get("reclaim_response"));map(item.get("receipt")).put("idempotent_replay",Boolean.TRUE);item.put("physical_progress",null);
            equal(true,terminal(item).receipt().idempotentReplay());
            if(terminal(item).physicalProgress()!=null) { throw new AssertionError("replay exposed fresh progress"); }
        });
        for(String bad:new String[]{"{\"receipt\":null,\"rece\\u0069pt\":null}","{\"trace\":\"\\uＦＦＦＦ\"}",repeat(" ",8193)}) {
            check("reclamation-malformed-"+bad.length(), () -> rejects(ClientException.Kind.PROTOCOL, () -> RetentionTerminalCodec.response(bytes(bad),RetentionTerminalKind.RECLAIM_RETIRED,SET)));
        }
    }
    private static Map<String,Object> token(int after) {
        Map<String,Object> cursor=new LinkedHashMap<String,Object>();cursor.put("version",BigInteger.ONE);cursor.put("catalog_epoch",new ArrayList<BigInteger>(Collections.nCopies(16,BigInteger.ZERO)));cursor.put("revision",MAX);
        cursor.put("after_generation",BigInteger.valueOf(after));cursor.put("state",null);cursor.put("authentication",Collections.nCopies(32,BigInteger.ZERO));
        Map<String,Object> result=new LinkedHashMap<String,Object>();result.put("cursor",cursor);result.put("observed_head",MAX);return result;
    }
    private static void pagination() throws Exception {
        Map<String,Object> item=copy(fixture.get("plan_response"));item.put("continuation",token(2));
        RetentionReclamationPlanResponse first=page(item,plan());
        RetentionReclamationPlanRequest request=plan().withContinuation(first.continuation());
        item.put("rows",Collections.emptyList());item.put("examined",BigInteger.ONE);item.put("continuation",token(3));
        equal(0,page(item,request).rows().size());
        for(Object[] bad:new Object[][]{{"observed_head",BigInteger.TEN},{"revision",BigInteger.TEN},{"examined",BigInteger.ZERO},{"continuation",token(2)}}) {
            Map<String,Object> changed=copy(item);changed.put((String)bad[0],bad[1]);rejects(ClientException.Kind.PROTOCOL, () -> page(changed,request));
        }
        Map<String,Object> changed=copy(item);list(map(map(changed.get("continuation")).get("cursor")).get("catalog_epoch")).set(0,BigInteger.ONE);
        rejects(ClientException.Kind.PROTOCOL, () -> page(changed,request));
    }
    private static void lifecycle() throws Exception {
        for(Object[] bad:new Object[][]{{"operation","discard_failed"},{"minimum_retired_commits",BigInteger.TEN},{"examined",BigInteger.ONE},{"examined",BigInteger.valueOf(257)},{"extra",Boolean.TRUE}}) {
            Map<String,Object> item=copy(fixture.get("plan_response"));item.put((String)bad[0],bad[1]);rejects(ClientException.Kind.PROTOCOL, () -> page(item,plan()));
        }
        for(Object[] bad:new Object[][]{{"retired_at",null},{"disposition","grace_pending"},{"state","unknown"},{"generation",BigInteger.ZERO},{"extra",Boolean.TRUE}}) {
            Map<String,Object> item=copy(fixture.get("plan_response"));map(list(item.get("rows")).get(0)).put((String)bad[0],bad[1]);rejects(ClientException.Kind.PROTOCOL, () -> page(item,plan()));
        }
        Map<String,Object> item=copy(fixture.get("plan_response"));Map<String,Object> row=map(list(item.get("rows")).get(0));row.put("retired_at",MAX);row.put("disposition","grace_pending");page(item,plan());
        item.put("operation","discard_failed");row.put("state","failed");row.put("retired_at",null);row.put("disposition","busy");page(item,new RetentionReclamationPlanRequest(RetentionTerminalKind.DISCARD_FAILED));
    }
    private static void caps() throws Exception {
        for(boolean planning:new boolean[]{false,true}) {for(int status:new int[]{200,409}) {
            check("reclamation-caps-"+planning+"-"+status, () -> {
                Recording stub=new Recording();stub.result=reply(status,repeat("x",planning?32769:8193),null);
                try(CogniviumClient client=client(stub)) {
                    rejects(ClientException.Kind.RESPONSE_TOO_LARGE, () -> {if(planning) {client.planRetentionReclamation(plan());}else {client.reclaimRetentionGenerations(new RetentionReclaimRequest(SET,MAX),"key");}});
                }
                equal(1,stub.calls.get());
            });
        }}
        check("reclamation-smaller-client-caps", () -> {
            Recording stub=new Recording();stub.result=reply(200,json(fixture.get("reclaim_response")),null);
            try(CogniviumClient client=new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").maxResponseBytes(32).build(),stub)) {
                rejects(ClientException.Kind.RESPONSE_TOO_LARGE, () -> client.reclaimRetentionGenerations(new RetentionReclaimRequest(SET,MAX),"key"));
            }
            Recording unused=new Recording();
            try(CogniviumClient client=new CogniviumClient(ClientConfig.builder("https://example.invalid","contract-token").maxRequestBytes(1).build(),unused)) {
                rejects(ClientException.Kind.REQUEST_TOO_LARGE, () -> client.discardFailedRetentionGenerations(new RetentionDiscardFailedRequest(SET,MAX),"key"));
            }
            equal(0,unused.calls.get());
        });
        check("reclamation-plan-page-above-old-proof-cap", () -> {
            String body=repeat(" ",2049)+json(fixture.get("plan_response"));equal(MAX,RetentionReclamationPlanCodec.page(bytes(body),plan()).revision());
            rejects(ClientException.Kind.PROTOCOL, () -> RetentionProofCodec.exact(bytes(body)));
        });
    }
    private static void errors() throws Exception {
        String raw="{\"code\":\"RETENTION_BUSY\",\"retryable\":true,\"message\":\"private/path\",\"trace_id\":\"original\",\"details\":{\"private\":\"private/path\"}}";
        for(int status:new int[]{403,409,500,503}) {
            check("reclamation-original-error-"+status, () -> {
                Recording stub=new Recording();stub.result=reply(status,raw,null);
                try(CogniviumClient client=client(stub)) {
                    try {client.discardFailedRetentionGenerations(new RetentionDiscardFailedRequest(SET,MAX),"original-key");throw new AssertionError("missing error");}
                    catch(ApiException error) {equal(status,error.getStatus());equal("RETENTION_BUSY",error.getCode());equal(Boolean.TRUE,error.isRetryable());equal("original",error.getTraceId());equal("private/path",error.getDetails().get("private"));if(!Arrays.equals(bytes(raw),error.getRawBody()) || error.toString().contains("private/path")) {throw new AssertionError("error drift");}}
                }
                equal(1,stub.calls.get());
            });
        }
        for(boolean timeout:new boolean[]{false,true}) {
            check("reclamation-single-exchange-unknown-result-"+timeout, () -> {
                final int[] count={0};HttpTransport stub=new TransportSpiContractTest.Stub() {
                    @Override public TransportResponse exchange(TransportRequest request) throws IOException {count[0]++;if(timeout) {throw new SocketTimeoutException("unknown");}throw new IOException("unknown");}
                };
                CogniviumClient client=client(stub);
                rejects(timeout?ClientException.Kind.TIMEOUT:ClientException.Kind.TRANSPORT, () -> client.reclaimRetentionGenerations(new RetentionReclaimRequest(SET,MAX),"key"));
                client.close();rejects(ClientException.Kind.INVALID_REQUEST, () -> client.reclaimRetentionGenerations(new RetentionReclaimRequest(SET,MAX),"key"));equal(1,count[0]);
            });
        }
    }
}
