package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import static io.cogniviumdb.RetentionTestJson.json;

/** Actual transport, complete language-neutral persistence and original-key replay. */
public final class RetentionReclamationLiveTest {
    private RetentionReclamationLiveTest() {}
    private static void require(boolean value,String message) { if(!value) {throw new AssertionError(message);} }
    private static CogniviumClient client(String base,String token) throws ClientException {
        return new CogniviumClient(ClientConfig.builder(base,token).allowInsecureLoopback(true).requestTimeoutMillis(5000).build());
    }
    private static void expected(ApiException error,int status,String code) {
        require(error.getStatus()==status && (code==null || code.equals(error.getCode())) && !error.isRetryable(),"unexpected terminal error");
    }
    @SuppressWarnings("unchecked") private static Map<String,Object> map(Object value) {return (Map<String,Object>)value;}
    @SuppressWarnings("unchecked") private static List<Object> list(Object value) {return (List<Object>)value;}
    private static Map<String,Object> load(Path path) throws Exception {
        require(Files.size(path)>0 && Files.size(path)<=32768,"saved bound");return JsonObjectParser.parseExact(Files.readAllBytes(path));
    }
    private static Map<String,Object> receipt(RetentionTerminalResponse value) {
        Map<String,Object> result=new LinkedHashMap<String,Object>();result.put("operation",value.operation().wireValue());result.put("generations",value.generations());result.put("state",value.state().wireValue());
        result.put("commit_seq",value.commitSeq());result.put("trace_id",value.traceId());result.put("idempotent_replay",Boolean.valueOf(value.idempotentReplay()));return result;
    }
    private static void replay(CogniviumClient client,Map<String,Object> value) throws Exception {
        RetentionTerminalHttpResponse result;
        String request=(String)value.get("request"),key=(String)value.get("key");
        if("reclaim".equals(value.get("operation"))) {result=client.reclaimRetentionGenerations(RetentionReclaimRequest.fromJson(request),key);}
        else {require("discard".equals(value.get("operation")),"operation");result=client.discardFailedRetentionGenerations(RetentionDiscardFailedRequest.fromJson(request),key);}
        Map<String,Object> expected=new LinkedHashMap<String,Object>(map(value.get("receipt")));expected.put("idempotent_replay",Boolean.TRUE);
        require(expected.equals(receipt(result.receipt())) && result.physicalProgress()==null,"original cross-language receipt changed");
    }
    public static void main(String[] args) throws Exception {
        require(args.length==3,"phase/base/path required");String phase=args[0],base=args[1];Path path=Paths.get(args[2]);
        Map<String,Object> original=new LinkedHashMap<String,Object>();
        try(CogniviumClient client=client(base,"native-terminal")) {
            if("before".equals(phase)) {
                for(String token:new String[]{"read-key","tenant-manager"}) {
                    try(CogniviumClient denied=client(base,token)) {
                        try {denied.planRetentionReclamation(new RetentionReclamationPlanRequest(RetentionTerminalKind.RECLAIM_RETIRED));throw new AssertionError("plan permission");}catch(ApiException error) {expected(error,403,"FORBIDDEN");}
                        try {denied.reclaimRetentionGenerations(new RetentionReclaimRequest(Arrays.asList(BigInteger.valueOf(2)),BigInteger.ONE),"java-denied");throw new AssertionError("reclaim permission");}catch(ApiException error) {expected(error,403,"FORBIDDEN");}
                        try {denied.discardFailedRetentionGenerations(new RetentionDiscardFailedRequest(Arrays.asList(BigInteger.valueOf(5),BigInteger.valueOf(7)),BigInteger.ONE),"java-denied");throw new AssertionError("discard permission");}catch(ApiException error) {expected(error,403,"FORBIDDEN");}
                    }
                }
                List<Object> records=new ArrayList<Object>();
                for(RetentionTerminalKind kind:RetentionTerminalKind.values()) {
                    RetentionReclamationPlanResponse page=client.planRetentionReclamation(new RetentionReclamationPlanRequest(kind).withLimit(1));require(page.continuation()!=null,"bounded continuation");
                    RetentionReclamationPlanResponse next=client.planRetentionReclamation(new RetentionReclamationPlanRequest(kind).withContinuation(page.continuation()));require(page.revision().equals(next.revision()) && page.observedHead().equals(next.observedHead()),"frozen page");
                    boolean reclaim=kind==RetentionTerminalKind.RECLAIM_RETIRED;String name=reclaim?"reclaim":"discard",key="java-terminal-"+name,wire;
                    RetentionTerminalHttpResponse result;
                    if(reclaim) {wire=new RetentionReclaimRequest(Arrays.asList(BigInteger.valueOf(2)),page.revision()).toJson();result=client.reclaimRetentionGenerations(RetentionReclaimRequest.fromJson(wire),key);}
                    else {wire=new RetentionDiscardFailedRequest(Arrays.asList(BigInteger.valueOf(5),BigInteger.valueOf(7)),page.revision()).toJson();result=client.discardFailedRetentionGenerations(RetentionDiscardFailedRequest.fromJson(wire),key);}
                    require(!result.receipt().idempotentReplay() && result.physicalProgress()!=null,"fresh terminal outcome");
                    Map<String,Object> value=new LinkedHashMap<String,Object>();value.put("operation",name);value.put("request",wire);value.put("key",key);value.put("receipt",receipt(result.receipt()));records.add(value);replay(client,value);
                    try {
                        if(reclaim) {RetentionReclaimRequest request=RetentionReclaimRequest.fromJson(wire);client.reclaimRetentionGenerations(request.withLimits(request.limits().withDeadlineMillis(29999)),key);}
                        else {RetentionDiscardFailedRequest request=RetentionDiscardFailedRequest.fromJson(wire);client.discardFailedRetentionGenerations(request.withLimits(request.limits().withDeadlineMillis(29999)),key);}
                        throw new AssertionError("persisted parameter drift");
                    }catch(ApiException error) {expected(error,409,"CONFLICT");}
                }
                original.put("records",records);original.put("continuation",null);
            }else {require("cross".equals(phase)||"after".equals(phase),"phase");original=load(path);}
            List<Object> values=list(("cross".equals(phase)?load(path.resolveSibling("go-terminal-cursor.json")):original).get("records"));require(values.size()==2,"two commands");for(Object value:values) {replay(client,map(value));}
            if("cross".equals(phase)) {RetentionReclamationPlanResponse page=client.planRetentionReclamation(new RetentionReclamationPlanRequest(RetentionTerminalKind.RECLAIM_RETIRED).withLimit(1));require(page.continuation()!=null,"restart cursor");original.put("continuation",page.continuation());}
            if("after".equals(phase)) {
                require(original.get("continuation") instanceof String,"persisted cursor");
                try {client.planRetentionReclamation(new RetentionReclamationPlanRequest(RetentionTerminalKind.RECLAIM_RETIRED).withContinuation((String)original.get("continuation")));throw new AssertionError("old cursor accepted");}catch(ApiException error) {expected(error,409,null);}
            }
        }
        if(!"after".equals(phase)) {
            if("before".equals(phase)) {Files.createFile(path,PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));}
            Files.write(path,json(original).getBytes(StandardCharsets.UTF_8),StandardOpenOption.WRITE,StandardOpenOption.TRUNCATE_EXISTING);
            try(FileChannel file=FileChannel.open(path,StandardOpenOption.WRITE)) {file.force(true);}
        }
        System.out.println("RETENTION TERMINAL JAVA "+phase+" PASS");
    }
}
