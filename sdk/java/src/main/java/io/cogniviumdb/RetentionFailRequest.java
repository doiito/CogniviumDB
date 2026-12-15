package io.cogniviumdb;

public final class RetentionFailRequest {
    private final String failureCode;
    private final int deadlineMillis;
    public RetentionFailRequest(String code) { this(code, 1000); }
    private RetentionFailRequest(String code, int deadline) { failureCode = code; deadlineMillis = deadline; }
    public RetentionFailRequest withDeadlineMillis(int value) { return new RetentionFailRequest(failureCode, value); }
    public String failureCode() { return failureCode; }
    public int deadlineMillis() { return deadlineMillis; }
}
