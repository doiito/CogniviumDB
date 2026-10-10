package io.cogniviumdb;

/** Original provider JSON is deliberately excluded from string representations. */
public final class RetentionRegisterRequest {
    private final String provider;
    private final String optionsJson;
    private final int deadlineMillis;
    public RetentionRegisterRequest(String provider, String optionsJson) { this(provider, optionsJson, 1000); }
    private RetentionRegisterRequest(String provider, String optionsJson, int deadline) {
        this.provider = provider; this.optionsJson = optionsJson; deadlineMillis = deadline;
    }
    public RetentionRegisterRequest withDeadlineMillis(int value) { return new RetentionRegisterRequest(provider, optionsJson, value); }
    public String provider() { return provider; }
    public String optionsJson() { return optionsJson; }
    public int deadlineMillis() { return deadlineMillis; }
    @Override public String toString() { return "RetentionRegisterRequest{optionsJson=[REDACTED]}"; }
}
