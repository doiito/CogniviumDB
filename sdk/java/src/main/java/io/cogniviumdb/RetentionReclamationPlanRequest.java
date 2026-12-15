package io.cogniviumdb;

import java.math.BigInteger;

/** Explicit policy and immutable finite request; no automatic paging or CAS refresh. */
public final class RetentionReclamationPlanRequest {
    private final RetentionTerminalKind operation;
    private final BigInteger grace;
    private final String continuation;
    private final int limit,examined,output;
    private final RetentionInspectionLimits limits;
    public RetentionReclamationPlanRequest(RetentionTerminalKind kind) {
        this(kind,BigInteger.ONE,null,64,256,32768,RetentionInspectionLimits.defaults());
    }
    private RetentionReclamationPlanRequest(RetentionTerminalKind kind,BigInteger age,String token,int rows,int work,int bytes,RetentionInspectionLimits budgets) {
        operation=kind;grace=age;continuation=token;limit=rows;examined=work;output=bytes;limits=budgets;
    }
    public RetentionReclamationPlanRequest withMinimumRetiredCommits(BigInteger value) { return new RetentionReclamationPlanRequest(operation,value,continuation,limit,examined,output,limits); }
    public RetentionReclamationPlanRequest withContinuation(String value) { return new RetentionReclamationPlanRequest(operation,grace,value,limit,examined,output,limits); }
    public RetentionReclamationPlanRequest withLimit(int value) { return new RetentionReclamationPlanRequest(operation,grace,continuation,value,examined,output,limits); }
    public RetentionReclamationPlanRequest withMaximumExamined(int value) { return new RetentionReclamationPlanRequest(operation,grace,continuation,limit,value,output,limits); }
    public RetentionReclamationPlanRequest withMaximumOutputBytes(int value) { return new RetentionReclamationPlanRequest(operation,grace,continuation,limit,examined,value,limits); }
    public RetentionReclamationPlanRequest withLimits(RetentionInspectionLimits value) { return new RetentionReclamationPlanRequest(operation,grace,continuation,limit,examined,output,value); }
    public RetentionTerminalKind operation() { return operation; }
    public BigInteger minimumRetiredCommits() { return grace; }
    public String continuation() { return continuation; }
    public int limit() { return limit; }
    public int maximumExamined() { return examined; }
    public int maximumOutputBytes() { return output; }
    public RetentionInspectionLimits limits() { return limits; }
}
