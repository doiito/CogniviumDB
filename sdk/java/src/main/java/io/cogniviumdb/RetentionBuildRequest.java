package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Immutable exact resource budgets; zero is meaningful only for external scratch. */
public final class RetentionBuildRequest {
    private final int deadlineMillis;
    private final Map<String, BigInteger> limits;
    private RetentionBuildRequest(int deadline, Map<String, BigInteger> values) {
        deadlineMillis = deadline;
        limits = Collections.unmodifiableMap(new LinkedHashMap<String, BigInteger>(values));
    }
    public static RetentionBuildRequest defaults() {
        Map<String, BigInteger> values = new LinkedHashMap<String, BigInteger>();
        values.put("maximum_workspace_bytes", BigInteger.valueOf(64L << 30));
        values.put("maximum_external_scratch_bytes", BigInteger.valueOf(64L << 30));
        values.put("maximum_combined_device_bytes", BigInteger.valueOf(128L << 30));
        values.put("maximum_operation_memory_bytes", BigInteger.valueOf(512L << 20));
        values.put("maximum_candidates", BigInteger.valueOf(10000000));
        values.put("maximum_logical_io_bytes", BigInteger.valueOf(128L << 30));
        values.put("maximum_device_io_bytes", BigInteger.valueOf(256L << 30));
        values.put("maximum_metadata_operations", BigInteger.valueOf(1000000));
        return new RetentionBuildRequest(3600000, values);
    }
    private RetentionBuildRequest with(String field, BigInteger value) {
        Map<String, BigInteger> copy = new LinkedHashMap<String, BigInteger>(limits);
        copy.put(field, value); return new RetentionBuildRequest(deadlineMillis, copy);
    }
    public RetentionBuildRequest withDeadlineMillis(int value) { return new RetentionBuildRequest(value, limits); }
    public RetentionBuildRequest withMaximumWorkspaceBytes(BigInteger value) { return with("maximum_workspace_bytes", value); }
    public RetentionBuildRequest withMaximumExternalScratchBytes(BigInteger value) { return with("maximum_external_scratch_bytes", value); }
    public RetentionBuildRequest withMaximumCombinedDeviceBytes(BigInteger value) { return with("maximum_combined_device_bytes", value); }
    public RetentionBuildRequest withMaximumOperationMemoryBytes(BigInteger value) { return with("maximum_operation_memory_bytes", value); }
    public RetentionBuildRequest withMaximumCandidates(BigInteger value) { return with("maximum_candidates", value); }
    public RetentionBuildRequest withMaximumLogicalIoBytes(BigInteger value) { return with("maximum_logical_io_bytes", value); }
    public RetentionBuildRequest withMaximumDeviceIoBytes(BigInteger value) { return with("maximum_device_io_bytes", value); }
    public RetentionBuildRequest withMaximumMetadataOperations(BigInteger value) { return with("maximum_metadata_operations", value); }
    public int deadlineMillis() { return deadlineMillis; }
    public BigInteger maximumWorkspaceBytes() { return limits.get("maximum_workspace_bytes"); }
    public BigInteger maximumExternalScratchBytes() { return limits.get("maximum_external_scratch_bytes"); }
    public BigInteger maximumCombinedDeviceBytes() { return limits.get("maximum_combined_device_bytes"); }
    public BigInteger maximumOperationMemoryBytes() { return limits.get("maximum_operation_memory_bytes"); }
    public BigInteger maximumCandidates() { return limits.get("maximum_candidates"); }
    public BigInteger maximumLogicalIoBytes() { return limits.get("maximum_logical_io_bytes"); }
    public BigInteger maximumDeviceIoBytes() { return limits.get("maximum_device_io_bytes"); }
    public BigInteger maximumMetadataOperations() { return limits.get("maximum_metadata_operations"); }
    Map<String, BigInteger> limits() { return limits; }
}
