package io.cogniviumdb;

/** Immutable bounded-page request. A null continuation or state means absent. */
public final class RetentionGenerationsRequest {
    private final int limit;
    private final int maximumExamined;
    private final int maximumOutputBytes;
    private final int deadlineMillis;
    private final RetentionLifecycleState state;
    private final String continuation;

    private RetentionGenerationsRequest(int rows, int work, int bytes, int deadline,
            RetentionLifecycleState filter, String cursor) {
        limit = rows; maximumExamined = work; maximumOutputBytes = bytes;
        deadlineMillis = deadline; state = filter; continuation = cursor;
    }
    public static RetentionGenerationsRequest defaults() {
        return new RetentionGenerationsRequest(64, 256, 32768, 1000, null, null);
    }
    public RetentionGenerationsRequest withLimit(int value) {
        return new RetentionGenerationsRequest(value, maximumExamined, maximumOutputBytes, deadlineMillis, state, continuation);
    }
    public RetentionGenerationsRequest withMaximumExamined(int value) {
        return new RetentionGenerationsRequest(limit, value, maximumOutputBytes, deadlineMillis, state, continuation);
    }
    public RetentionGenerationsRequest withMaximumOutputBytes(int value) {
        return new RetentionGenerationsRequest(limit, maximumExamined, value, deadlineMillis, state, continuation);
    }
    public RetentionGenerationsRequest withDeadlineMillis(int value) {
        return new RetentionGenerationsRequest(limit, maximumExamined, maximumOutputBytes, value, state, continuation);
    }
    public RetentionGenerationsRequest withState(RetentionLifecycleState value) {
        return new RetentionGenerationsRequest(limit, maximumExamined, maximumOutputBytes, deadlineMillis, value, continuation);
    }
    public RetentionGenerationsRequest withContinuation(String value) {
        return new RetentionGenerationsRequest(limit, maximumExamined, maximumOutputBytes, deadlineMillis, state, value);
    }
    public int limit() { return limit; }
    public int maximumExamined() { return maximumExamined; }
    public int maximumOutputBytes() { return maximumOutputBytes; }
    public int deadlineMillis() { return deadlineMillis; }
    public RetentionLifecycleState state() { return state; }
    public String continuation() { return continuation; }
}
