package io.cogniviumdb;

/** A finite remote session; not a credential or durable restart cursor. */
public final class RetentionCatchUpSessionRequest {
    private final String session;
    public RetentionCatchUpSessionRequest(String session) { this.session = session; }
    public String session() { return session; }
    @Override public String toString() { return "RetentionCatchUpSessionRequest{session=[REDACTED]}"; }
}
