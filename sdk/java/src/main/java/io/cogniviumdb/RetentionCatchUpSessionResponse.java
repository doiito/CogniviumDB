package io.cogniviumdb;

/** Immutable observation and finite server-owned lease identifier. */
public final class RetentionCatchUpSessionResponse {
    private final String session;
    private final RetentionCatchUpResponse observation;
    RetentionCatchUpSessionResponse(String session, RetentionCatchUpResponse observation) {
        this.session = session; this.observation = observation;
    }
    public String session() { return session; }
    public RetentionCatchUpResponse observation() { return observation; }
    @Override public String toString() { return "RetentionCatchUpSessionResponse{session=[REDACTED]}"; }
}
