package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Immutable exact server-work budgets, independent of network timeout. */
public final class RetentionInspectionLimits {
    private final int deadlineMillis;
    private final Map<String, BigInteger> resources;
    private RetentionInspectionLimits(int deadline, Map<String, BigInteger> values) {
        deadlineMillis = deadline;
        resources = Collections.unmodifiableMap(new LinkedHashMap<String, BigInteger>(values));
    }
    public static RetentionInspectionLimits defaults() {
        Map<String, BigInteger> values = new LinkedHashMap<String, BigInteger>();
        values.put("maximum_candidates", BigInteger.valueOf(10000000));
        values.put("maximum_logical_io_bytes", BigInteger.valueOf(128L << 30));
        values.put("maximum_device_io_bytes", BigInteger.valueOf(256L << 30));
        values.put("maximum_metadata_operations", BigInteger.valueOf(1000000));
        return new RetentionInspectionLimits(30000, values);
    }
    private RetentionInspectionLimits with(String field, BigInteger value) {
        Map<String, BigInteger> values = new LinkedHashMap<String, BigInteger>(resources);
        values.put(field, value); return new RetentionInspectionLimits(deadlineMillis, values);
    }
    public RetentionInspectionLimits withDeadlineMillis(int value) { return new RetentionInspectionLimits(value, resources); }
    public RetentionInspectionLimits withMaximumCandidates(BigInteger value) { return with("maximum_candidates", value); }
    public RetentionInspectionLimits withMaximumLogicalIoBytes(BigInteger value) { return with("maximum_logical_io_bytes", value); }
    public RetentionInspectionLimits withMaximumDeviceIoBytes(BigInteger value) { return with("maximum_device_io_bytes", value); }
    public RetentionInspectionLimits withMaximumMetadataOperations(BigInteger value) { return with("maximum_metadata_operations", value); }
    public int deadlineMillis() { return deadlineMillis; }
    public BigInteger maximumCandidates() { return resources.get("maximum_candidates"); }
    public BigInteger maximumLogicalIoBytes() { return resources.get("maximum_logical_io_bytes"); }
    public BigInteger maximumDeviceIoBytes() { return resources.get("maximum_device_io_bytes"); }
    public BigInteger maximumMetadataOperations() { return resources.get("maximum_metadata_operations"); }
    Map<String, BigInteger> resources() { return resources; }
}
