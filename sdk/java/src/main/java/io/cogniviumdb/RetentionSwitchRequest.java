package io.cogniviumdb;

import java.math.BigInteger;

/** Explicit CAS; a null constructor argument means first activation, not inference. */
public final class RetentionSwitchRequest {
    private final BigInteger expectedActive;
    private final RetentionSwitchLimits limits;
    public RetentionSwitchRequest(BigInteger expectedActive) {
        this(expectedActive, RetentionSwitchLimits.defaults());
    }
    private RetentionSwitchRequest(BigInteger expectedActive, RetentionSwitchLimits limits) {
        this.expectedActive = expectedActive;
        this.limits = limits;
    }
    public RetentionSwitchRequest withLimits(RetentionSwitchLimits value) {
        return new RetentionSwitchRequest(expectedActive, value);
    }
    public BigInteger expectedActive() { return expectedActive; }
    public RetentionSwitchLimits limits() { return limits; }
}
