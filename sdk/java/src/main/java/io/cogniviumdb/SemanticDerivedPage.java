package io.cogniviumdb;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;

public final class SemanticDerivedPage {
    private final List<Map<String, Object>> rows;
    private final BigInteger snapshotSeq;
    private final int examined;
    private final String continuation;

    SemanticDerivedPage(List<Map<String, Object>> values, BigInteger snapshot, int scanned,
            String cursor) {
        rows = SemanticPageCodec.immutableRows(values);
        snapshotSeq = snapshot;
        examined = scanned;
        continuation = cursor;
    }

    public List<Map<String, Object>> rows() { return rows; }
    public BigInteger snapshotSeq() { return snapshotSeq; }
    public int examined() { return examined; }
    public String continuation() { return continuation; }
}
