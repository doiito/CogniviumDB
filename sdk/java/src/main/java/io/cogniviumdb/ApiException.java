package io.cogniviumdb;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

public final class ApiException extends Exception {
    private static final long serialVersionUID = 1L;

    private final int status;
    private final String code;
    private final boolean retryable;
    private final String traceId;
    private final Map<String, String> details;
    private final byte[] rawBody;

    ApiException(
            int status,
            String code,
            boolean retryable,
            String message,
            String traceId,
            Map<String, String> details,
            byte[] rawBody) {
        super(message);
        this.status = status;
        this.code = code;
        this.retryable = retryable;
        this.traceId = traceId;
        this.details = Collections.unmodifiableMap(new LinkedHashMap<String, String>(details));
        this.rawBody = rawBody.clone();
    }

    public int getStatus() {
        return status;
    }

    public String getCode() {
        return code;
    }

    public boolean isRetryable() {
        return retryable;
    }

    public String getTraceId() {
        return traceId;
    }

    public Map<String, String> getDetails() {
        return details;
    }

    public byte[] getRawBody() {
        return rawBody.clone();
    }

    /** Known bounded observations only; parsing errors never replace this API error. */
    public RetentionBuildProgress retentionBuildProgress() throws ClientException {
        return RetentionWriteCodec.progress(details.get("retention_build_progress_v1"));
    }

    @Override
    public String toString() {
        return "CogniviumDB HTTP " + status + " " + code + " (trace " + traceId + ")";
    }
}
