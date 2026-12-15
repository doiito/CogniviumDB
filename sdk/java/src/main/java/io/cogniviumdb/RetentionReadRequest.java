package io.cogniviumdb;

/** Immutable server-work deadline; transport timeouts are configured separately. */
public final class RetentionReadRequest {
    private final int deadlineMillis;
    private RetentionReadRequest(int deadline) { deadlineMillis = deadline; }
    public static RetentionReadRequest defaults() { return new RetentionReadRequest(1000); }
    public RetentionReadRequest withDeadlineMillis(int value) { return new RetentionReadRequest(value); }
    public int deadlineMillis() { return deadlineMillis; }
}
