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
    static String inspection(RetentionInspectionLimits limits) throws ClientException {
        if (limits == null) { throw RawJsonObject.invalid(); }
        RetentionWriteCodec.deadline(limits.deadlineMillis(),604800000);
        StringBuilder wire = new StringBuilder("{\"deadline_ms\":").append(limits.deadlineMillis());
        appendResources(wire,limits.resources());
        return wire.append('}').toString();
    }
    static RetentionInspectionLimits inspection(Object raw) throws ClientException {
        Map<String,Object> values = RetentionCodec.object(raw,new String[] {"deadline_ms","maximum_candidates","maximum_logical_io_bytes",
            "maximum_device_io_bytes","maximum_metadata_operations"},new String[0],new String[0],new String[0]);
        BigInteger deadline = (BigInteger) values.get("deadline_ms");
        if (deadline.signum() <= 0 || deadline.compareTo(BigInteger.valueOf(604800000)) > 0) { throw RawJsonObject.invalid(); }
        RetentionInspectionLimits limits = RetentionInspectionLimits.defaults().withDeadlineMillis(deadline.intValue())
            .withMaximumCandidates((BigInteger)values.get("maximum_candidates"))
            .withMaximumLogicalIoBytes((BigInteger)values.get("maximum_logical_io_bytes"))
            .withMaximumDeviceIoBytes((BigInteger)values.get("maximum_device_io_bytes"))
            .withMaximumMetadataOperations((BigInteger)values.get("maximum_metadata_operations"));
        inspection(limits);
        return limits;
    }
}
