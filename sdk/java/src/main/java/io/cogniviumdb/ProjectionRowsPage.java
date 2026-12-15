package io.cogniviumdb;

import java.math.BigInteger;
import java.util.List;
import java.util.Map;

public final class ProjectionRowsPage {
    private final List<Map<String, Object>> rows;
    private final BigInteger snapshotSeq;
    private final BigInteger generation;
    private final int examined;
    private final String continuation;

    ProjectionRowsPage(List<Map<String, Object>> values, BigInteger snapshot,
            BigInteger selectedGeneration, int scanned, String cursor) {
        rows = SemanticPageCodec.immutableRows(values);
        snapshotSeq = snapshot;
        generation = selectedGeneration;
        examined = scanned;
        continuation = cursor;
    }

    public List<Map<String, Object>> rows() { return rows; }
    public BigInteger snapshotSeq() { return snapshotSeq; }
    public BigInteger generation() { return generation; }
    public int examined() { return examined; }
    public String continuation() { return continuation; }
}
