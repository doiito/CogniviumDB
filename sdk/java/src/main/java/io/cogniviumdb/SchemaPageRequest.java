package io.cogniviumdb;

public final class SchemaPageRequest {
    private final String continuation;
    private final int limit;
    private final int maximumOutputBytes;
    private final int deadlineMillis;

    private SchemaPageRequest(String cursor, int rows, int bytes, int deadline) {
        continuation = cursor;
        limit = rows;
        maximumOutputBytes = bytes;
        deadlineMillis = deadline;
    }

    public static SchemaPageRequest defaults() {
        return new SchemaPageRequest(null, 16, 4 * 1024 * 1024, 1000);
    }

    public SchemaPageRequest withContinuation(String value) {
        return new SchemaPageRequest(value, limit, maximumOutputBytes, deadlineMillis);
    }
    public SchemaPageRequest withLimit(int value) {
        return new SchemaPageRequest(continuation, value, maximumOutputBytes, deadlineMillis);
    }
    public SchemaPageRequest withMaximumOutputBytes(int value) {
        return new SchemaPageRequest(continuation, limit, value, deadlineMillis);
    }
    public SchemaPageRequest withDeadlineMillis(int value) {
        return new SchemaPageRequest(continuation, limit, maximumOutputBytes, value);
    }

    public String continuation() { return continuation; }
    public int limit() { return limit; }
    public int maximumOutputBytes() { return maximumOutputBytes; }
    public int deadlineMillis() { return deadlineMillis; }
}
