package io.cogniviumdb;

import java.net.URI;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Immutable request admitted by CogniviumClient; not a public raw-endpoint bypass. */
public final class TransportRequest {
    private final URI origin;
    private final String method;
    private final String pathAndQuery;
    private final Map<String, String> headers;
    private final byte[] body;
    private final long deadlineNanos;
    private final int connectTimeoutMillis;
    private final int maxResponseBytes;
    private final byte[] encodedHead;

    TransportRequest(URI origin, String method, String pathAndQuery, Map<String, String> headers,
            byte[] body, long deadlineNanos, int connectTimeoutMillis, int maxResponseBytes) throws ClientException {
        this.origin = origin;
        this.method = method;
        this.pathAndQuery = pathAndQuery;
        this.headers = Collections.unmodifiableMap(new LinkedHashMap<String, String>(headers));
        this.body = body == null ? null : body.clone();
        this.deadlineNanos = deadlineNanos;
        this.connectTimeoutMillis = connectTimeoutMillis;
        this.maxResponseBytes = maxResponseBytes;
        this.encodedHead = Http1Codec.requestHead(this);
    }

    public URI origin() { return origin; }
    public String method() { return method; }
    public String pathAndQuery() { return pathAndQuery; }
    public Map<String, String> headers() { return headers; }
    public byte[] body() { return body == null ? null : body.clone(); }
    public long deadlineNanos() { return deadlineNanos; }
    public int connectTimeoutMillis() { return connectTimeoutMillis; }
    public int maxResponseBytes() { return maxResponseBytes; }
    byte[] bodyBytes() { return body; }
    byte[] headBytes() { return encodedHead; }

    @Override public String toString() {
        return "TransportRequest{method=" + method + ", headers=[REDACTED], path=[REDACTED], body=[REDACTED]}";
    }
}
