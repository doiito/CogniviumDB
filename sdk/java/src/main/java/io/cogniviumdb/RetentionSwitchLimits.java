package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Map;

/** Immutable exact work budgets; not a network timeout or larger server configuration. */
public final class RetentionSwitchLimits {
    private final int maximumTailCommits;
    private final RetentionInspectionLimits inspection;
    private RetentionSwitchLimits(RetentionInspectionLimits value, int tail) {
        inspection = value;
        maximumTailCommits = tail;
    }
    public static RetentionSwitchLimits defaults() {
        return new RetentionSwitchLimits(RetentionInspectionLimits.defaults(), 64);
    }
    public RetentionSwitchLimits withDeadlineMillis(int value) { return new RetentionSwitchLimits(inspection.withDeadlineMillis(value), maximumTailCommits); }
    public RetentionSwitchLimits withMaximumTailCommits(int value) { return new RetentionSwitchLimits(inspection, value); }
    public RetentionSwitchLimits withMaximumCandidates(BigInteger value) { return new RetentionSwitchLimits(inspection.withMaximumCandidates(value), maximumTailCommits); }
    public RetentionSwitchLimits withMaximumLogicalIoBytes(BigInteger value) { return new RetentionSwitchLimits(inspection.withMaximumLogicalIoBytes(value), maximumTailCommits); }
    public RetentionSwitchLimits withMaximumDeviceIoBytes(BigInteger value) { return new RetentionSwitchLimits(inspection.withMaximumDeviceIoBytes(value), maximumTailCommits); }
    public RetentionSwitchLimits withMaximumMetadataOperations(BigInteger value) { return new RetentionSwitchLimits(inspection.withMaximumMetadataOperations(value), maximumTailCommits); }
    public int deadlineMillis() { return inspection.deadlineMillis(); }
    public int maximumTailCommits() { return maximumTailCommits; }
    public BigInteger maximumCandidates() { return inspection.maximumCandidates(); }
    public BigInteger maximumLogicalIoBytes() { return inspection.maximumLogicalIoBytes(); }
    public BigInteger maximumDeviceIoBytes() { return inspection.maximumDeviceIoBytes(); }
    public BigInteger maximumMetadataOperations() { return inspection.maximumMetadataOperations(); }
    Map<String, BigInteger> resources() { return inspection.resources(); }
}
