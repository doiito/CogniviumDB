package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Map;

/** Shared exact nonzero resource encoding for inspection and CAS switching. */
final class RetentionLimitsCodec {
    private RetentionLimitsCodec() {}
    static void appendResources(StringBuilder wire, Map<String, BigInteger> resources) throws ClientException {
        for (Map.Entry<String, BigInteger> entry : resources.entrySet()) {
            BigInteger value = RetentionCodec.generation(entry.getValue());
            wire.append(",\"").append(entry.getKey()).append("\":").append(value);
        }
    }
}
