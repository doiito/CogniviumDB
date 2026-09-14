package io.cogniviumdb;

public final class RequestOptions {
    private final String idempotencyKey;
    private final int timeoutMillis;
    private final String approvalBearerToken;

    private RequestOptions(String idempotencyKey, int timeoutMillis, String approvalBearerToken) {
        this.idempotencyKey = idempotencyKey;
        this.timeoutMillis = timeoutMillis;
        this.approvalBearerToken = approvalBearerToken;
    }

    public static RequestOptions defaults() {
        return new RequestOptions(null, 0, null);
    }

    public static RequestOptions idempotent(String key) {
        return new RequestOptions(key, 0, null);
    }

    public static RequestOptions approved(String token) {
        return new RequestOptions(null, 0, token);
    }

    public RequestOptions withTimeoutMillis(int value) {
        return new RequestOptions(idempotencyKey, value, approvalBearerToken);
    }

    String idempotencyKey() {
        return idempotencyKey;
    }

    int timeoutMillis() {
        return timeoutMillis;
    }

    String approvalBearerToken() {
        return approvalBearerToken;
    }

    @Override
    public String toString() {
        return "RequestOptions{idempotencyKey=" + idempotencyKey
                + ", timeoutMillis=" + timeoutMillis
                + ", approvalBearerToken=" + (approvalBearerToken == null ? "" : "[REDACTED]")
                + "}";
    }
}
