package io.cogniviumdb;

import java.math.BigInteger;

public final class RetentionWriteResponse {
    private final BigInteger generation;
    private final RetentionLifecycleState state;
    private final BigInteger commitSeq;
    private final String traceId;
    private final boolean idempotentReplay;
    RetentionWriteResponse(BigInteger generation, RetentionLifecycleState state, BigInteger commit,
            String trace, boolean replay) {
        this.generation = generation; this.state = state; commitSeq = commit; traceId = trace; idempotentReplay = replay;
    }
    public BigInteger generation() { return generation; }
    public RetentionLifecycleState state() { return state; }
    public BigInteger commitSeq() { return commitSeq; }
    public String traceId() { return traceId; }
    public boolean idempotentReplay() { return idempotentReplay; }
}
