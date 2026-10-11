package io.cogniviumdb;

import java.math.BigInteger;

/** Explicit CAS, including null for first activation; never inferred from health. */
public final class RetentionCatchUpSessionSwitchRequest {
    private final String session;
    private final BigInteger expectedActive;
    public RetentionCatchUpSessionSwitchRequest(String session, BigInteger expectedActive) {
        this.session = session; this.expectedActive = expectedActive;
    }
    public String session() { return session; }
    public BigInteger expectedActive() { return expectedActive; }
    @Override public String toString() { return "RetentionCatchUpSessionSwitchRequest{session=[REDACTED]}"; }
}
