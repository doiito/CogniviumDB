package io.cogniviumdb;

import java.nio.charset.StandardCharsets;

public final class Response {
    private final int status;
    private final String protocolVersion;
    private final String traceId;
    private final byte[] body;

    Response(int status, String protocolVersion, String traceId, byte[] body) {
        this.status = status;
        this.protocolVersion = protocolVersion;
        this.traceId = traceId;
        this.body = body.clone();
    }

    public int getStatus() {
        return status;
    }

    public String getProtocolVersion() {
        return protocolVersion;
    }

    public String getTraceId() {
        return traceId;
    }

    public byte[] getBody() {
        return body.clone();
    }

    public String getBodyUtf8() {
        return new String(body, StandardCharsets.UTF_8);
    }
}
