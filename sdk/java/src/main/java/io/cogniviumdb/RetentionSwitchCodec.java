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
        RetentionSwitchLimits limits = request.limits();
        RetentionWriteCodec.deadline(limits.deadlineMillis(), 604800000);
        RetentionWriteCodec.deadline(limits.maximumTailCommits(), 64);
        StringBuilder wire = new StringBuilder("{\"expected_active\":").append(expected)
                .append(",\"limits\":{\"deadline_ms\":").append(limits.deadlineMillis())
                .append(",\"maximum_tail_commits\":").append(limits.maximumTailCommits());
        RetentionLimitsCodec.appendResources(wire, limits.resources());
        return wire.append("}}").toString().getBytes(StandardCharsets.UTF_8);
    }
}
