package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import static io.cogniviumdb.RetentionTestJson.json;

/** Real socket transport, Go handoff, finite lease lifecycle and TERM confirmation. */
public final class RetentionCatchUpLiveTest {
    private RetentionCatchUpLiveTest() {}
    private static void require(boolean value,String message) { if (!value) { throw new AssertionError(message); } }
    @SuppressWarnings("unchecked") private static Map<String,Object> map(Object value) { return (Map<String,Object>)value; }
    @SuppressWarnings("unchecked") private static List<Object> list(Object value) { return (List<Object>)value; }
    private static BigInteger number(Map<String,Object> value,String field) { return (BigInteger)value.get(field); }
    private static CogniviumClient client(String base) throws ClientException {
        return new CogniviumClient(ClientConfig.builder(base,"native-catch").allowInsecureLoopback(true).requestTimeoutMillis(5000).build());
    }
    private static void unknown(CogniviumClient client,String session) throws Exception {
        try { client.retentionCatchUpStatus(new RetentionCatchUpSessionRequest(session)); throw new AssertionError("old session accepted"); }
        catch (ApiException error) { require(error.getStatus()==404 && !error.isRetryable(),"unknown session failure"); }
    }
    private static Map<String,Object> load(Path path) throws Exception {
        require(Files.size(path)>0 && Files.size(path)<=32768,"saved bound"); return JsonObjectParser.parseExact(Files.readAllBytes(path));
    }
    private static Map<String,Object> receipt(RetentionWriteResponse value) {
        Map<String,Object> result=new LinkedHashMap<String,Object>();result.put("generation",value.generation());
        result.put("commit_seq",value.commitSeq());result.put("trace_id",value.traceId());return result;
    }
    private static void record(Map<String,Object> state,String operation,String key,BigInteger expected,RetentionWriteResponse result) {
        Map<String,Object> value=new LinkedHashMap<String,Object>();value.put("operation",operation);value.put("key",key);
        value.put("prepare",state.get("prepare"));value.put("expected",expected);value.put("receipt",receipt(result));list(state.get("receipts")).add(value);
        require(!result.idempotentReplay() && result.commitSeq().equals(number(state,"head").add(BigInteger.ONE)),"fresh exact commit");state.put("head",result.commitSeq());
    }
    private static void prepare(CogniviumClient client,Map<String,Object> value,int generation) throws Exception {
        RetentionCatchUpRequest request=new RetentionCatchUpRequest(BigInteger.valueOf(generation));
        RetentionCatchUpSessionResponse response=client.catchUpRetentionGeneration(request);
        value.put("session",response.session());value.put("prepare",JsonObjectParser.parseExact(request.toJson().getBytes(StandardCharsets.UTF_8)));
        require(response.observation().observedHead().equals(number(value,"head")),"prepared head");
    }
    public static void main(String[] args) throws Exception {
        require(args.length==3,"phase/base/path required");String phase=args[0];Path path=Paths.get(args[2]);Map<String,Object> value=load(path);
        try (CogniviumClient client=client(args[1])) {
            String token=(String)value.get("session");RetentionCatchUpSessionRequest session=new RetentionCatchUpSessionRequest(token);
            if ("advance-activate".equals(phase)) {
                RetentionCatchUpSessionResponse status=client.retentionCatchUpStatus(session);
                require(status.observation().generation().equals(BigInteger.ONE),"Go prepare target");
                RetentionWriteResponse suffix=client.registerRetentionGeneration(new RetentionRegisterRequest("retention.paged","{\"version\":1}"),"native-catch-suffix");
                require(suffix.generation().equals(BigInteger.valueOf(3)) && suffix.commitSeq().equals(number(value,"head").add(BigInteger.ONE)),"actual suffix");value.put("head",suffix.commitSeq());
                RetentionCatchUpSessionResponse advanced=client.advanceRetentionCatchUpSession(session);
                require(advanced.observation().observedHead().equals(number(value,"head")) && advanced.observation().examinedCommits().signum()>0,"suffix advanced");
                require(client.retentionCatchUpStatus(session).observation().examinedCommits().equals(advanced.observation().examinedCommits()),"same-head reused");
                RetentionWriteResponse result=client.activateRetentionCatchUpSession(new RetentionCatchUpSessionSwitchRequest(token,null),"native-catch-activate-1");
                require(result.generation().equals(BigInteger.ONE),"activation target");record(value,"activate","native-catch-activate-1",null,result);unknown(client,token);prepare(client,value,2);
            } else if ("rollback-refresh".equals(phase)) {
                require(client.retentionCatchUpStatus(session).observation().state()==RetentionLifecycleState.RETIRED,"Go retired target");
                RetentionWriteResponse result=client.rollbackRetentionCatchUpSession(new RetentionCatchUpSessionSwitchRequest(token,BigInteger.valueOf(2)),"native-catch-rollback");
                require(result.generation().equals(BigInteger.ONE),"rollback target");record(value,"rollback","native-catch-rollback",BigInteger.valueOf(2),result);unknown(client,token);
                try (CogniviumClient observer=new CogniviumClient(ClientConfig.builder(args[1],"read-key").allowInsecureLoopback(true).requestTimeoutMillis(5000).build())) {
                    RetentionHealthResponse before=observer.retentionHealth(null);prepare(client,value,1);
                    RetentionCatchUpResponse refreshed=client.refreshRetentionCatchUpSession(new RetentionCatchUpSessionRequest((String)value.get("session")));
                    require(refreshed.state()==RetentionLifecycleState.ACTIVE && refreshed.observedHead().equals(number(value,"head")),"active refresh");
                    RetentionHealthResponse after=observer.retentionHealth(null);require(before.catalogRevision().equals(after.catalogRevision()) && before.runtimeDurableHead().equals(after.runtimeDurableHead()),"refresh wrote durable state");
                }
                prepare(client,value,2);String cancelled=(String)value.get("session");
                require(client.cancelRetentionCatchUpSession(new RetentionCatchUpSessionRequest(cancelled)).released(),"cancel release");unknown(client,cancelled);prepare(client,value,2);
            } else {
                require("after".equals(phase),"phase");unknown(client,token);require(list(value.get("receipts")).size()==3,"three originals");
                for (Object raw:list(value.get("receipts"))) {
                    Map<String,Object> entry=map(raw);RetentionCatchUpRequest original=RetentionCatchUpRequest.fromJson(json(entry.get("prepare")));
                    RetentionSwitchRequest request=new RetentionSwitchRequest((BigInteger)entry.get("expected")).withLimits(original.limits());
                    RetentionWriteResponse result;
                    if ("activate".equals(entry.get("operation"))) { result=client.activateRetentionGeneration(original.generation(),request,(String)entry.get("key")); }
                    else { require("rollback".equals(entry.get("operation")),"operation");result=client.rollbackRetentionGeneration(original.generation(),request,(String)entry.get("key")); }
                    require(result.idempotentReplay() && result.state()==RetentionLifecycleState.ACTIVE && receipt(result).equals(entry.get("receipt")),"original confirmation changed");
                }
                prepare(client,value,2);require(client.cancelRetentionCatchUpSession(new RetentionCatchUpSessionRequest((String)value.get("session"))).released(),"new cancel");
            }
        }
        if (!"after".equals(phase)) {
            Files.write(path,json(value).getBytes(StandardCharsets.UTF_8),StandardOpenOption.WRITE,StandardOpenOption.TRUNCATE_EXISTING);
            try (FileChannel file=FileChannel.open(path,StandardOpenOption.WRITE)) { file.force(true); }
        }
        System.out.println("RETENTION CATCH-UP JAVA "+phase+" PASS");
    }
}
