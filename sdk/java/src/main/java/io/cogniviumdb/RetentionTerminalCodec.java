package io.cogniviumdb;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;
import static io.cogniviumdb.RetentionReclamationCodec.*;

final class RetentionTerminalCodec {
    private RetentionTerminalCodec() {}
    static RetentionTerminalHttpResponse response(byte[] body,RetentionTerminalKind kind,List<BigInteger> expected) throws ClientException {
        Map<String,Object> item=RetentionCodec.object(RetentionProofCodec.exact(body,8192),NONE,NONE,NONE,new String[]{"receipt","physical_progress"});
        Map<String,Object> receipt=RetentionCodec.object(item.get("receipt"),new String[]{"commit_seq"},NONE,new String[]{"idempotent_replay"},new String[]{"operation","generations","state","trace_id"});
        Object raw=receipt.get("generations");
        if(!(raw instanceof List) || !expected.equals(raw) || !kind.wireValue().equals(receipt.get("operation"))
            || !"reclaimed".equals(receipt.get("state")) || number(receipt,"commit_seq").signum()==0) { throw RetentionCodec.protocol(); }
        String trace=RetentionWriteCodec.trace(receipt.get("trace_id"));
        boolean replay=((Boolean)receipt.get("idempotent_replay")).booleanValue();
        if(replay==(item.get("physical_progress")!=null)) { throw RetentionCodec.protocol(); }
        RetentionTerminalProgress progress=null;
        if(item.get("physical_progress")!=null) {
            Map<String,Object> p=RetentionCodec.object(item.get("physical_progress"),new String[]{"quarantined","quarantined_bytes","physical_pending"},NONE,NONE,NONE);
            BigInteger q=number(p,"quarantined"),bytes=number(p,"quarantined_bytes"),pending=number(p,"physical_pending"),total=q.add(pending);
            if(total.compareTo(RetentionCodec.U64_MAX)>0 || total.compareTo(BigInteger.valueOf(expected.size()))>0
                || kind==RetentionTerminalKind.RECLAIM_RETIRED && !total.equals(BigInteger.valueOf(expected.size()))
                || q.signum()==0 && bytes.signum()!=0) { throw RetentionCodec.protocol(); }
            progress=new RetentionTerminalProgress(q,bytes,pending);
        }
        return new RetentionTerminalHttpResponse(new RetentionTerminalResponse(kind,expected,number(receipt,"commit_seq"),trace,replay),progress);
    }
}
