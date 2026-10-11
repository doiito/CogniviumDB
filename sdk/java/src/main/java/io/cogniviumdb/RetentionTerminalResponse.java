package io.cogniviumdb;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public final class RetentionTerminalResponse {
    private final RetentionTerminalKind operation;
    private final List<BigInteger> generations;
    private final BigInteger commitSeq;
    private final String traceId;
    private final boolean replay;
    RetentionTerminalResponse(RetentionTerminalKind kind,List<BigInteger> values,BigInteger commit,String trace,boolean originalReplay) {
        operation=kind;generations=Collections.unmodifiableList(new ArrayList<BigInteger>(values));commitSeq=commit;traceId=trace;replay=originalReplay;
    }
    public RetentionTerminalKind operation() { return operation; }
    public List<BigInteger> generations() { return generations; }
    public RetentionLifecycleState state() { return RetentionLifecycleState.RECLAIMED; }
    public BigInteger commitSeq() { return commitSeq; }
    public String traceId() { return traceId; }
    public boolean idempotentReplay() { return replay; }
}
