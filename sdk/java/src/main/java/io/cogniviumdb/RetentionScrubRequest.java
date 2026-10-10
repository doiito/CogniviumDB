package io.cogniviumdb;

/** One fresh immutable-base inspection; never an idempotent mutation or cached proof. */
public final class RetentionScrubRequest {
    private final RetentionInspectionLimits limits;
    private RetentionScrubRequest(RetentionInspectionLimits value) { limits = value; }
    public static RetentionScrubRequest defaults() { return new RetentionScrubRequest(RetentionInspectionLimits.defaults()); }
    public RetentionScrubRequest withLimits(RetentionInspectionLimits value) { return new RetentionScrubRequest(value); }
    public RetentionInspectionLimits limits() { return limits; }
}
