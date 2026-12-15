package io.cogniviumdb;

import java.math.BigInteger;

public final class SemanticDerivedPageRequest implements SemanticPageRequestView {
    private final BigInteger snapshotSeq;
    private final String continuation;
    private final int limit;
    private final int maximumExamined;
    private final int maximumOutputBytes;
    private final int deadlineMillis;

    private SemanticDerivedPageRequest(BigInteger snapshot, String cursor, int rows,
            int examined, int bytes, int deadline) {
        snapshotSeq = snapshot;
        continuation = cursor;
        limit = rows;
        maximumExamined = examined;
        maximumOutputBytes = bytes;
        deadlineMillis = deadline;
    }

    public static SemanticDerivedPageRequest defaults() {
        return new SemanticDerivedPageRequest(null, null, 16, 4096, 4 * 1024 * 1024, 1000);
    }

    public SemanticDerivedPageRequest withSnapshotSeq(BigInteger value) {
        return new SemanticDerivedPageRequest(value, continuation, limit, maximumExamined,
                maximumOutputBytes, deadlineMillis);
    }
    public SemanticDerivedPageRequest withContinuation(String value) {
        return new SemanticDerivedPageRequest(snapshotSeq, value, limit, maximumExamined,
                maximumOutputBytes, deadlineMillis);
    }
    public SemanticDerivedPageRequest withLimit(int value) {
        return new SemanticDerivedPageRequest(snapshotSeq, continuation, value, maximumExamined,
                maximumOutputBytes, deadlineMillis);
    }
    public SemanticDerivedPageRequest withMaximumExamined(int value) {
        return new SemanticDerivedPageRequest(snapshotSeq, continuation, limit, value,
                maximumOutputBytes, deadlineMillis);
    }
    public SemanticDerivedPageRequest withMaximumOutputBytes(int value) {
        return new SemanticDerivedPageRequest(snapshotSeq, continuation, limit, maximumExamined,
                value, deadlineMillis);
    }
    public SemanticDerivedPageRequest withDeadlineMillis(int value) {
        return new SemanticDerivedPageRequest(snapshotSeq, continuation, limit, maximumExamined,
                maximumOutputBytes, value);
    }

    public BigInteger snapshotSeq() { return snapshotSeq; }
    @Override public String continuation() { return continuation; }
    @Override public int limit() { return limit; }
    @Override public int maximumExamined() { return maximumExamined; }
    @Override public int maximumOutputBytes() { return maximumOutputBytes; }
    @Override public int deadlineMillis() { return deadlineMillis; }
}
