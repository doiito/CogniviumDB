package io.cogniviumdb;

public final class RequestOptions {
    private final String idempotencyKey;
    private final int timeoutMillis;

    private RequestOptions(String idempotencyKey, int timeoutMillis) {
        this.idempotencyKey = idempotencyKey;
        this.timeoutMillis = timeoutMillis;
    }

    public static RequestOptions defaults() {
        return new RequestOptions(null, 0);
    }

    public static RequestOptions idempotent(String key) {
        return new RequestOptions(key, 0);
    }

    public RequestOptions withTimeoutMillis(int value) {
        return new RequestOptions(idempotencyKey, value);
    }

    String idempotencyKey() {
        return idempotencyKey;
    }

    int timeoutMillis() {
        return timeoutMillis;
    }
}
