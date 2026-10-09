package io.cogniviumdb;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public final class RetentionGenerationsResponse {
    private final List<RetentionGenerationMetadata> rows;
    private final BigInteger revision;
    private final int examined;
    private final String continuation;
    RetentionGenerationsResponse(List<RetentionGenerationMetadata> values, BigInteger version,
            int work, String cursor) {
        rows = Collections.unmodifiableList(new ArrayList<RetentionGenerationMetadata>(values));
        revision = version; examined = work; continuation = cursor;
    }
    public List<RetentionGenerationMetadata> rows() { return rows; }
    public BigInteger revision() { return revision; }
    public int examined() { return examined; }
    /** Opaque JSON token to pass unchanged to withContinuation; null means exhausted. */
    public String continuation() { return continuation; }
}
