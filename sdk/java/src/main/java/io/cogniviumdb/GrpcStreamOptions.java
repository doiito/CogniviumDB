package io.cogniviumdb;

import java.nio.charset.StandardCharsets;

public final class GrpcStreamOptions {
    private final String purpose;
    private final String workspace;
    private final int pageRows;
    private final QueryExecution execution;
    private final int maxPages;
    private final int maxRows;
    private final int maxStreamBytes;
    private final int timeoutMillis;

    private GrpcStreamOptions(Builder builder) {
        this.purpose = builder.purpose;
        this.workspace = builder.workspace;
        this.pageRows = builder.pageRows;
        this.execution = builder.execution;
        this.maxPages = builder.maxPages;
        this.maxRows = builder.maxRows;
        this.maxStreamBytes = builder.maxStreamBytes;
        this.timeoutMillis = builder.timeoutMillis;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String getPurpose() { return purpose; }
    public String getWorkspace() { return workspace; }
    public int getPageRows() { return pageRows; }
    public QueryExecution getExecution() { return execution; }
    public int getMaxPages() { return maxPages; }
    public int getMaxRows() { return maxRows; }
    public int getMaxStreamBytes() { return maxStreamBytes; }
    public int getTimeoutMillis() { return timeoutMillis; }

    public static final class Builder {
        private String purpose = "";
        private String workspace = "";
        private int pageRows = 1000;
        private QueryExecution execution = QueryExecution.MATERIALIZED;
        private int maxPages = 100;
        private int maxRows = 100000;
        private int maxStreamBytes;
        private int timeoutMillis;

        private Builder() {}

        public Builder purpose(String value) { purpose = value; return this; }
        public Builder workspace(String value) { workspace = value; return this; }
        public Builder pageRows(int value) { pageRows = value; return this; }
        public Builder execution(QueryExecution value) { execution = value; return this; }
        public Builder maxPages(int value) { maxPages = value; return this; }
        public Builder maxRows(int value) { maxRows = value; return this; }
        public Builder maxStreamBytes(int value) { maxStreamBytes = value; return this; }
        public Builder timeoutMillis(int value) { timeoutMillis = value; return this; }

        public GrpcStreamOptions build() throws ClientException {
            validateContext("purpose", purpose);
            validateContext("workspace", workspace);
            if (pageRows < 1 || pageRows > 4096 || execution == null
                    || maxPages < 1 || maxPages > 10000
                    || maxRows < 1 || maxRows > 10000000
                    || maxStreamBytes < 0 || maxStreamBytes > ClientConfig.MAX_MESSAGE_BYTES
                    || timeoutMillis < 0 || timeoutMillis > ClientConfig.MAX_TIMEOUT_MILLIS) {
                throw invalid("gRPC stream options exceed their page, row, byte or timeout boundary");
            }
            return new GrpcStreamOptions(this);
        }
    }

    private static void validateContext(String name, String value) throws ClientException {
        if (value == null) {
            throw invalid(name + " must be bounded canonical ASCII");
        }
        if (value.isEmpty()) { return; }
        byte[] encoded = value.getBytes(StandardCharsets.US_ASCII);
        if (encoded.length < 1 || encoded.length > 256 || !value.equals(value.trim())) {
            throw invalid(name + " must be bounded canonical ASCII");
        }
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (current < 0x20 || current > 0x7e) {
                throw invalid(name + " must be bounded canonical ASCII");
            }
        }
    }

    private static ClientException invalid(String message) {
        return new ClientException(ClientException.Kind.INVALID_REQUEST, message);
    }
}
