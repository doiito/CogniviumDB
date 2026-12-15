package io.cogniviumdb;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/** Immutable bounded response. Header names are normalized to lower case. */
public final class TransportResponse {
    private final int status;
    private final Map<String, String> headers;
    private final byte[] body;

    public TransportResponse(int status, Map<String, String> headers, byte[] body) throws ClientException {
        if (status < 200 || status > 599 || headers == null || body == null) { throw Http1Codec.protocol(); }
        Map<String, String> copy = new LinkedHashMap<String, String>();
        long bytes = 0L;
        if (headers.size() > Http1Codec.MAX_FIELDS) { throw Http1Codec.protocol(); }
        for (Map.Entry<String, String> field : headers.entrySet()) {
            String name = field.getKey();
            String value = field.getValue();
            if (name == null || value == null || name.length() > Http1Codec.MAX_RESPONSE_HEADERS
                    || value.length() > Http1Codec.MAX_RESPONSE_HEADERS
                    || !Http1Codec.token(name) || !Http1Codec.headerValue(value)) { throw Http1Codec.protocol(); }
            bytes += name.length() + value.getBytes(java.nio.charset.StandardCharsets.UTF_8).length + 4L;
            if (bytes > Http1Codec.MAX_RESPONSE_HEADERS
                    || copy.put(name.toLowerCase(Locale.ROOT), value) != null) {
                throw Http1Codec.protocol();
            }
        }
        if (body.length > ClientConfig.MAX_MESSAGE_BYTES) {
            throw Http1Codec.tooLarge();
        }
        this.status = status;
        this.headers = Collections.unmodifiableMap(copy);
        this.body = body.clone();
    }

    public int status() { return status; }
    public Map<String, String> headers() { return headers; }
    public String header(String name) { return headers.get(name.toLowerCase(Locale.ROOT)); }
    public byte[] body() { return body.clone(); }
    byte[] bodyBytes() { return body; }

    @Override public String toString() {
        return "TransportResponse{status=" + status + ", headers=[REDACTED], body=[REDACTED]}";
    }
}
