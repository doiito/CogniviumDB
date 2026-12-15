package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import static io.cogniviumdb.RetentionReclamationCodec.*;

/** Frozen-head advisory parsing; no MAC authentication or physical lease. */
final class RetentionReclamationPlanCodec {
    private RetentionReclamationPlanCodec() {}
    static final class Token {
        final Map<String,Object> cursor;
        final BigInteger head;
        Token(Map<String,Object> values,BigInteger observed) { cursor=values;head=observed; }
        String json() { return "{\"cursor\":"+RetentionCodec.encodeToken(cursor)+",\"observed_head\":"+head+"}"; }
    }
    static Token token(Object raw) throws ClientException {
        Map<String,Object> item=RetentionCodec.object(raw,new String[]{"observed_head"},NONE,NONE,new String[]{"cursor"});
        Map<String,Object> cursor=RetentionCodec.token(item.get("cursor"));
        Token result=new Token(cursor,number(item,"observed_head"));
        if(cursor.get("state")!=null || result.json().getBytes(StandardCharsets.UTF_8).length>512) { throw RetentionCodec.protocol(); }
        return result;
    }
    static Token validate(RetentionReclamationPlanRequest request) throws ClientException {
        if(request==null || request.operation()==null) { throw RawJsonObject.invalid(); }
        RetentionCodec.generation(request.minimumRetiredCommits());
        if(request.operation()==RetentionTerminalKind.DISCARD_FAILED && !BigInteger.ONE.equals(request.minimumRetiredCommits())
            || request.limit()<1 || request.limit()>256 || request.maximumExamined()<1 || request.maximumExamined()>4096
            || request.maximumOutputBytes()<4096 || request.maximumOutputBytes()>131072) { throw RawJsonObject.invalid(); }
        RetentionLimitsCodec.inspection(request.limits());
        if(request.continuation()==null) { return null; }
        try { return token(RetentionProofCodec.exact(RawJsonObject.utf8(request.continuation(),512),512)); }
        catch(ClientException error) { throw RawJsonObject.invalid(); }
    }
    static byte[] command(RetentionReclamationPlanRequest request) throws ClientException {
        validate(request);
        return ("{\"operation\":\""+request.operation().wireValue()+"\",\"minimum_retired_commits\":"+request.minimumRetiredCommits()
            +",\"continuation\":"+quote(request.continuation())+",\"limit\":"+request.limit()+",\"maximum_examined\":"+request.maximumExamined()
            +",\"maximum_output_bytes\":"+request.maximumOutputBytes()+",\"limits\":"+RetentionLimitsCodec.inspection(request.limits())+"}").getBytes(StandardCharsets.UTF_8);
    }
    static RetentionReclamationPlanResponse page(byte[] body,RetentionReclamationPlanRequest request) throws ClientException {
        Map<String,Object> item=RetentionCodec.object(RetentionProofCodec.exact(body,request.maximumOutputBytes()),
            new String[]{"revision","observed_head","minimum_retired_commits","examined"},NONE,NONE,new String[]{"operation","rows","continuation"});
        BigInteger revision=number(item,"revision"),head=number(item,"observed_head"),grace=number(item,"minimum_retired_commits"),examined=number(item,"examined");
        Token old=validate(request);
        if(!request.operation().wireValue().equals(item.get("operation")) || !grace.equals(request.minimumRetiredCommits()) || !(item.get("rows") instanceof List)) { throw RetentionCodec.protocol(); }
        List<?> raw=(List<?>)item.get("rows");
        if(raw.size()>request.limit() || examined.compareTo(BigInteger.valueOf(raw.size()))<0 || examined.compareTo(BigInteger.valueOf(request.maximumExamined()))>0
            || old!=null && (!old.head.equals(head) || !old.cursor.get("revision").equals(revision))) { throw RetentionCodec.protocol(); }
        BigInteger start=old==null?BigInteger.ZERO:number(old.cursor,"after_generation"),after=start;
        List<RetentionReclamationPlanRow> rows=new ArrayList<RetentionReclamationPlanRow>();
        RetentionLifecycleState expected=request.operation()==RetentionTerminalKind.RECLAIM_RETIRED?RetentionLifecycleState.RETIRED:RetentionLifecycleState.FAILED;
        for(Object value:raw) {
            Map<String,Object> row=RetentionCodec.object(value,new String[]{"generation"},new String[]{"retired_at","artifact_bytes"},NONE,new String[]{"state","disposition"});
            BigInteger generation=number(row,"generation"),retired=number(row,"retired_at");
            if(generation.compareTo(after)<=0) { throw RetentionCodec.protocol(); }after=generation;
            RetentionLifecycleState state=RetentionLifecycleState.parse(row.get("state"));
            RetentionReclamationDisposition disposition=RetentionReclamationDisposition.parse(row.get("disposition"));
            boolean valid=disposition==RetentionReclamationDisposition.INCOMPATIBLE_LIFECYCLE;
            if(state==expected) {
                valid=disposition==RetentionReclamationDisposition.ELIGIBLE || disposition==RetentionReclamationDisposition.BUSY;
                if(state==RetentionLifecycleState.RETIRED) {
                    if(retired==null || retired.compareTo(head)>0) { throw RetentionCodec.protocol(); }
                    if(head.subtract(retired).compareTo(grace)<0) { valid=disposition==RetentionReclamationDisposition.GRACE_PENDING; }
                }
            }
            if(!valid) { throw RetentionCodec.protocol(); }
            rows.add(new RetentionReclamationPlanRow(generation,state,retired,number(row,"artifact_bytes"),disposition));
        }
        String continuation=null;
        if(item.get("continuation")!=null) {
            Token next=token(item.get("continuation"));
            if(examined.signum()==0 || !next.head.equals(head) || !next.cursor.get("revision").equals(revision)
                || number(next.cursor,"after_generation").compareTo(after)<0 || number(next.cursor,"after_generation").compareTo(start)<=0
                || old!=null && !old.cursor.get("catalog_epoch").equals(next.cursor.get("catalog_epoch"))) { throw RetentionCodec.protocol(); }
            continuation=next.json();
        }
        return new RetentionReclamationPlanResponse(request.operation(),revision,head,grace,examined.intValue(),rows,continuation);
    }
}
