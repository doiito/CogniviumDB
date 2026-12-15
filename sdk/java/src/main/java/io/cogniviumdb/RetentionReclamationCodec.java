package io.cogniviumdb;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/** Complete normalized persistence, independent of identity/key storage and transport. */
final class RetentionReclamationCodec {
    static final String[] NONE=new String[0];
    private RetentionReclamationCodec() {}
    static BigInteger number(Map<String,Object> value,String field) { return (BigInteger)value.get(field); }
    static String command(RetentionTerminalParameters parameters,BigInteger grace,RetentionInspectionLimits limits) throws ClientException {
        StringBuilder wire=new StringBuilder("{\"generations\":").append(parameters.generations)
            .append(",\"expected_catalog_revision\":").append(parameters.revision);
        if(grace!=null) { wire.append(",\"minimum_retired_commits\":").append(RetentionCodec.generation(grace)); }
        return wire.append(",\"limits\":").append(RetentionLimitsCodec.inspection(limits)).append('}').toString();
    }
    static String quote(String text) {
        if(text==null) { return "null"; }
        StringBuilder wire=new StringBuilder("\"");
        for(int index=0;index<text.length();index++) {
            char c=text.charAt(index);
            if(c=='"' || c=='\\') { wire.append('\\').append(c); }
            else if(c<32) { String hex=Integer.toHexString(c);wire.append("\\u");for(int pad=hex.length();pad<4;pad++) { wire.append('0'); }wire.append(hex); }
            else { wire.append(c); }
        }
        return wire.append('"').toString();
    }
    static final class Decoded {
        final RetentionTerminalParameters parameters;
        final BigInteger grace;
        final RetentionInspectionLimits limits;
        Decoded(RetentionTerminalParameters p,BigInteger age,RetentionInspectionLimits budgets) { parameters=p;grace=age;limits=budgets; }
    }
    static Decoded decode(String text,boolean reclaim) throws ClientException {
        try {
            Map<String,Object> wire=RetentionCodec.object(RetentionProofCodec.exact(RawJsonObject.utf8(text,8192),8192),
                reclaim?new String[]{"expected_catalog_revision","minimum_retired_commits"}:new String[]{"expected_catalog_revision"},
                NONE,NONE,new String[]{"generations","limits"});
            Object raw=wire.get("generations");
            if(!(raw instanceof List) || ((List<?>)raw).isEmpty() || ((List<?>)raw).size()>256) { throw RawJsonObject.invalid(); }
            List<BigInteger> values=new ArrayList<BigInteger>();
            for(Object value:(List<?>)raw) { if(!(value instanceof BigInteger)) { throw RawJsonObject.invalid(); }values.add((BigInteger)value); }
            RetentionTerminalParameters parameters=new RetentionTerminalParameters(values,number(wire,"expected_catalog_revision"));
            BigInteger grace=reclaim?RetentionCodec.generation(number(wire,"minimum_retired_commits")):null;
            return new Decoded(parameters,grace,RetentionLimitsCodec.inspection(wire.get("limits")));
        } catch(ClientException error) { throw RawJsonObject.invalid(); }
    }
}
