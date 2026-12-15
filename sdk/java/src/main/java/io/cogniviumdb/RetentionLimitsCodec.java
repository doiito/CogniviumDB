package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Map;

/** Shared exact nonzero resource encoding for inspection and CAS switching. */
final class RetentionLimitsCodec {
    private RetentionLimitsCodec() {}
    static String switchLimits(RetentionSwitchLimits limits) throws ClientException {
        if (limits == null) { throw RawJsonObject.invalid(); }
        RetentionWriteCodec.deadline(limits.deadlineMillis(),604800000);
        RetentionWriteCodec.deadline(limits.maximumTailCommits(),64);
        StringBuilder wire = new StringBuilder("{\"deadline_ms\":").append(limits.deadlineMillis())
            .append(",\"maximum_tail_commits\":").append(limits.maximumTailCommits());
        appendResources(wire,limits.resources());
        return wire.append('}').toString();
    }
    static RetentionSwitchLimits switchLimits(Object raw) throws ClientException {
        Map<String,Object> item = RetentionCodec.object(raw,new String[] {"deadline_ms","maximum_tail_commits","maximum_candidates",
            "maximum_logical_io_bytes","maximum_device_io_bytes","maximum_metadata_operations"},new String[0],new String[0],new String[0]);
        BigInteger deadline = (BigInteger)item.get("deadline_ms"), tail = (BigInteger)item.get("maximum_tail_commits");
        if (deadline.compareTo(BigInteger.valueOf(604800000)) > 0 || tail.compareTo(BigInteger.valueOf(64)) > 0) { throw RawJsonObject.invalid(); }
        RetentionSwitchLimits limits = RetentionSwitchLimits.defaults().withDeadlineMillis(deadline.intValue())
            .withMaximumTailCommits(tail.intValue()).withMaximumCandidates((BigInteger)item.get("maximum_candidates"))
            .withMaximumLogicalIoBytes((BigInteger)item.get("maximum_logical_io_bytes"))
            .withMaximumDeviceIoBytes((BigInteger)item.get("maximum_device_io_bytes"))
            .withMaximumMetadataOperations((BigInteger)item.get("maximum_metadata_operations"));
        switchLimits(limits);
        return limits;
    }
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
