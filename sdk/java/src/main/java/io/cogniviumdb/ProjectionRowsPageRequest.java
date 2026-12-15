package io.cogniviumdb;

import java.math.BigInteger;

public final class ProjectionRowsPageRequest implements SemanticPageRequestView {
    private final BigInteger generation;
    private final String continuation;
    private final int limit;
    private final int maximumExamined;
    private final int maximumOutputBytes;
    private final int deadlineMillis;

    private ProjectionRowsPageRequest(BigInteger selectedGeneration, String cursor, int rows,
            int examined, int bytes, int deadline) {
        generation = selectedGeneration;
        continuation = cursor;
        limit = rows;
        maximumExamined = examined;
        maximumOutputBytes = bytes;
        deadlineMillis = deadline;
    }

    public static ProjectionRowsPageRequest defaults() {
        return new ProjectionRowsPageRequest(null, null, 16, 4096, 4 * 1024 * 1024, 1000);
    }

    public ProjectionRowsPageRequest withGeneration(BigInteger value) {
        return new ProjectionRowsPageRequest(value, continuation, limit, maximumExamined,
                maximumOutputBytes, deadlineMillis);
    }
    public ProjectionRowsPageRequest withContinuation(String value) {
        return new ProjectionRowsPageRequest(generation, value, limit, maximumExamined,
                maximumOutputBytes, deadlineMillis);
    }
    public ProjectionRowsPageRequest withLimit(int value) {
        return new ProjectionRowsPageRequest(generation, continuation, value, maximumExamined,
                maximumOutputBytes, deadlineMillis);
    }
    public ProjectionRowsPageRequest withMaximumExamined(int value) {
        return new ProjectionRowsPageRequest(generation, continuation, limit, value,
                maximumOutputBytes, deadlineMillis);
    }
    public ProjectionRowsPageRequest withMaximumOutputBytes(int value) {
        return new ProjectionRowsPageRequest(generation, continuation, limit, maximumExamined,
                value, deadlineMillis);
    }
    public ProjectionRowsPageRequest withDeadlineMillis(int value) {
        return new ProjectionRowsPageRequest(generation, continuation, limit, maximumExamined,
                maximumOutputBytes, value);
    }

    public BigInteger generation() { return generation; }
    @Override public String continuation() { return continuation; }
    @Override public int limit() { return limit; }
    @Override public int maximumExamined() { return maximumExamined; }
    @Override public int maximumOutputBytes() { return maximumOutputBytes; }
    @Override public int deadlineMillis() { return deadlineMillis; }
}
