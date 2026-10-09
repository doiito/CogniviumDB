package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Map;

/** Immutable metadata. Nullable integer fields return null, never a sentinel. */
public final class RetentionGenerationMetadata {
    private final BigInteger generation;
    private final BigInteger targetSeq;
    private final BigInteger baseSeq;
    private final BigInteger deltaSeq;
    private final BigInteger artifactBytes;
    private final BigInteger activatedAt;
    private final BigInteger retiredAt;
    private final BigInteger reclaimedAt;
    private final RetentionLifecycleState state;
    private final boolean hasFailure;
    RetentionGenerationMetadata(Map<String, Object> values, RetentionLifecycleState lifecycle) {
        generation = (BigInteger) values.get("generation");
        targetSeq = (BigInteger) values.get("target_seq");
        baseSeq = (BigInteger) values.get("base_seq");
        deltaSeq = (BigInteger) values.get("delta_seq");
        artifactBytes = (BigInteger) values.get("artifact_bytes");
        activatedAt = (BigInteger) values.get("activated_at");
        retiredAt = (BigInteger) values.get("retired_at");
        reclaimedAt = (BigInteger) values.get("reclaimed_at");
        state = lifecycle; hasFailure = ((Boolean) values.get("has_failure")).booleanValue();
    }
    public BigInteger generation() { return generation; }
    public BigInteger targetSeq() { return targetSeq; }
    public BigInteger baseSeq() { return baseSeq; }
    public BigInteger deltaSeq() { return deltaSeq; }
    public BigInteger artifactBytes() { return artifactBytes; }
    public BigInteger activatedAt() { return activatedAt; }
    public BigInteger retiredAt() { return retiredAt; }
    public BigInteger reclaimedAt() { return reclaimedAt; }
    public RetentionLifecycleState state() { return state; }
    public boolean hasFailure() { return hasFailure; }
}
