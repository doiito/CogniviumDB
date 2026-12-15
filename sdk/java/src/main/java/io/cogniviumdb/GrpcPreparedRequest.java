package io.cogniviumdb;

import java.util.Map;

final class GrpcPreparedRequest {
    private final byte[] frame;
    private final String purpose;
    private final String workspace;
    private final int timeoutMillis;
    private final int maximumPages;
    private final int maximumRows;
    private final int maximumStreamBytes;
    private final int maximumPageBytes;

    private GrpcPreparedRequest(byte[] frame, GrpcStreamOptions options, int timeoutMillis,
                                int maximumStreamBytes, int maximumPageBytes) {
        this.frame = frame;
        this.purpose = options.getPurpose();
        this.workspace = options.getWorkspace();
        this.timeoutMillis = timeoutMillis;
        this.maximumPages = options.getMaxPages();
        this.maximumRows = options.getMaxRows();
        this.maximumStreamBytes = maximumStreamBytes;
        this.maximumPageBytes = maximumPageBytes;
    }

    static GrpcPreparedRequest prepare(ClientConfig config, Map<String, Object> query,
                                       GrpcStreamOptions options) throws ClientException {
        if (config == null || options == null) {
            throw invalid("gRPC client configuration and stream options are required");
        }
        int timeoutMillis = options.getTimeoutMillis() == 0
                ? config.requestTimeoutMillis() : options.getTimeoutMillis();
        int maximumStreamBytes = options.getMaxStreamBytes() == 0
                ? config.maxResponseBytes() : options.getMaxStreamBytes();
        if (timeoutMillis < 1 || timeoutMillis > config.requestTimeoutMillis()
                || maximumStreamBytes < 1
                || maximumStreamBytes > ClientConfig.MAX_MESSAGE_BYTES) {
            throw invalid("gRPC stream options exceed the client timeout or byte boundary");
        }
        byte[] queryJson = GrpcJson.encodeQuery(query, config.maxRequestBytes());
        byte[] message = GrpcCodec.encodeRequest(queryJson, options.getPageRows(),
                options.getExecution().wireValue());
        byte[] frame = GrpcCodec.frame(message);
        return new GrpcPreparedRequest(frame, options, timeoutMillis, maximumStreamBytes,
                config.maxResponseBytes());
    }

    byte[] frame() { return frame; }
    String purpose() { return purpose; }
    String workspace() { return workspace; }
    int timeoutMillis() { return timeoutMillis; }
    int maximumPages() { return maximumPages; }
    int maximumRows() { return maximumRows; }
    int maximumStreamBytes() { return maximumStreamBytes; }
    int maximumPageBytes() { return maximumPageBytes; }

    private static ClientException invalid(String message) {
        return new ClientException(ClientException.Kind.INVALID_REQUEST, message);
    }
}
