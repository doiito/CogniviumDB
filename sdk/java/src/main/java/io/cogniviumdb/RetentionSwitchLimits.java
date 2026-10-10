package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Immutable exact work budgets; not a network timeout or larger server configuration. */
public final class RetentionSwitchLimits {
    private final int deadlineMillis;
    private final int maximumTailCommits;
    private final Map<String, BigInteger> resources;
    private RetentionSwitchLimits(int deadline, int tail, Map<String, BigInteger> resources) {
        deadlineMillis = deadline;
        maximumTailCommits = tail;
        this.resources = Collections.unmodifiableMap(new LinkedHashMap<String, BigInteger>(resources));
    }
    public static RetentionSwitchLimits defaults() {
        Map<String, BigInteger> values = new LinkedHashMap<String, BigInteger>();
        values.put("maximum_candidates", BigInteger.valueOf(10000000));
        values.put("maximum_logical_io_bytes", BigInteger.valueOf(128L << 30));
        values.put("maximum_device_io_bytes", BigInteger.valueOf(256L << 30));
        values.put("maximum_metadata_operations", BigInteger.valueOf(1000000));
        return new RetentionSwitchLimits(30000, 64, values);
    }
    private RetentionSwitchLimits with(String field, BigInteger value) {
        Map<String, BigInteger> values = new LinkedHashMap<String, BigInteger>(resources);
        values.put(field, value); return new RetentionSwitchLimits(deadlineMillis, maximumTailCommits, values);
    }
    public RetentionSwitchLimits withDeadlineMillis(int value) { return new RetentionSwitchLimits(value, maximumTailCommits, resources); }
    public RetentionSwitchLimits withMaximumTailCommits(int value) { return new RetentionSwitchLimits(deadlineMillis, value, resources); }
    public RetentionSwitchLimits withMaximumCandidates(BigInteger value) { return with("maximum_candidates", value); }
    public RetentionSwitchLimits withMaximumLogicalIoBytes(BigInteger value) { return with("maximum_logical_io_bytes", value); }
    public RetentionSwitchLimits withMaximumDeviceIoBytes(BigInteger value) { return with("maximum_device_io_bytes", value); }
    public RetentionSwitchLimits withMaximumMetadataOperations(BigInteger value) { return with("maximum_metadata_operations", value); }
    public int deadlineMillis() { return deadlineMillis; }
    public int maximumTailCommits() { return maximumTailCommits; }
    public BigInteger maximumCandidates() { return resources.get("maximum_candidates"); }
    public BigInteger maximumLogicalIoBytes() { return resources.get("maximum_logical_io_bytes"); }
    public BigInteger maximumDeviceIoBytes() { return resources.get("maximum_device_io_bytes"); }
    public BigInteger maximumMetadataOperations() { return resources.get("maximum_metadata_operations"); }
    Map<String, BigInteger> resources() { return resources; }
}
