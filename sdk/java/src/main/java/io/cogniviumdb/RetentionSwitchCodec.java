package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;

/** Pure fixed-shape encoder; no CAS refresh, hidden key or transport bypass. */
final class RetentionSwitchCodec {
    private RetentionSwitchCodec() {}
    static byte[] command(BigInteger generation, RetentionSwitchRequest request, boolean rollback) throws ClientException {
        RetentionCodec.generation(generation);
        if (request == null || request.limits() == null) { throw RawJsonObject.invalid(); }
        BigInteger expected = request.expectedActive();
        if (expected == null) {
            if (rollback) { throw RawJsonObject.invalid(); }
        } else if (RetentionCodec.generation(expected).equals(generation)) { throw RawJsonObject.invalid(); }
        return ("{\"expected_active\":" + expected + ",\"limits\":" + RetentionLimitsCodec.switchLimits(request.limits())
            + "}").getBytes(StandardCharsets.UTF_8);
    }
}
