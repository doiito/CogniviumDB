package io.cogniviumdb;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** One bounded immutable set/CAS snapshot, shared by both terminal commands. */
final class RetentionTerminalParameters {
    final List<BigInteger> generations;
    final BigInteger revision;
    RetentionTerminalParameters(List<BigInteger> values,BigInteger expectedRevision) throws ClientException {
        revision=RetentionCodec.generation(expectedRevision);
        if(values==null || values.isEmpty() || values.size()>256) { throw RawJsonObject.invalid(); }
        List<BigInteger> copy=new ArrayList<BigInteger>(values.size());
        BigInteger previous=BigInteger.ZERO;
        for(BigInteger value:values) {
            RetentionCodec.generation(value);
            if(value.compareTo(previous)<=0 || copy.size()>=256) { throw RawJsonObject.invalid(); }
            copy.add(value); previous=value;
        }
        if(copy.isEmpty()) { throw RawJsonObject.invalid(); }
        generations=Collections.unmodifiableList(copy);
    }
}
