package io.cogniviumdb;

import java.math.BigInteger;

/** Immutable one-page request. Keep throughSeq fixed when following nextAfterSeq. */
public final class QueryAuditReadRequest {
    private final BigInteger throughSeq;
    private final BigInteger afterSeq;
    private final int maxRows;
    private final int maxMaterializedBytes;
    private final int deadlineMillis;

    private QueryAuditReadRequest(BigInteger through, BigInteger after, int rows, int bytes, int deadline) {
        throughSeq = through; afterSeq = after; maxRows = rows;
        maxMaterializedBytes = bytes; deadlineMillis = deadline;
    }
    public static QueryAuditReadRequest defaults() {
        return new QueryAuditReadRequest(null, BigInteger.ZERO, 16, 65536, 30000);
    }
    public QueryAuditReadRequest withThroughSeq(BigInteger value) {
        return new QueryAuditReadRequest(value, afterSeq, maxRows, maxMaterializedBytes, deadlineMillis);
    }
    public QueryAuditReadRequest withAfterSeq(BigInteger value) {
        return new QueryAuditReadRequest(throughSeq, value, maxRows, maxMaterializedBytes, deadlineMillis);
    }
    public QueryAuditReadRequest withMaxRows(int value) {
        return new QueryAuditReadRequest(throughSeq, afterSeq, value, maxMaterializedBytes, deadlineMillis);
    }
    public QueryAuditReadRequest withMaxMaterializedBytes(int value) {
        return new QueryAuditReadRequest(throughSeq, afterSeq, maxRows, value, deadlineMillis);
    }
    public QueryAuditReadRequest withDeadlineMillis(int value) {
        return new QueryAuditReadRequest(throughSeq, afterSeq, maxRows, maxMaterializedBytes, value);
    }
    public BigInteger throughSeq() { return throughSeq; }
    public BigInteger afterSeq() { return afterSeq; }
    public int maxRows() { return maxRows; }
    public int maxMaterializedBytes() { return maxMaterializedBytes; }
    public int deadlineMillis() { return deadlineMillis; }
}
