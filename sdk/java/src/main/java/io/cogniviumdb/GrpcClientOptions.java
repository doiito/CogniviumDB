package io.cogniviumdb;

public final class GrpcClientOptions {
    private final int maxConcurrentStreams;
    private final int closeTimeoutMillis;

    private GrpcClientOptions(Builder builder) {
        this.maxConcurrentStreams = builder.maxConcurrentStreams;
        this.closeTimeoutMillis = builder.closeTimeoutMillis;
    }

    public static Builder builder() {
        return new Builder();
    }

    public int getMaxConcurrentStreams() {
        return maxConcurrentStreams;
    }

    public int getCloseTimeoutMillis() {
        return closeTimeoutMillis;
    }

    public static final class Builder {
        private int maxConcurrentStreams = 32;
        private int closeTimeoutMillis = 3000;

        private Builder() {}

        public Builder maxConcurrentStreams(int value) {
            this.maxConcurrentStreams = value;
            return this;
        }

        public Builder closeTimeoutMillis(int value) {
            this.closeTimeoutMillis = value;
            return this;
        }

        public GrpcClientOptions build() throws ClientException {
            if (maxConcurrentStreams < 1 || maxConcurrentStreams > 128) {
                throw invalid("max concurrent gRPC streams must be within 1..=128");
            }
            if (closeTimeoutMillis < 1 || closeTimeoutMillis > 30000) {
                throw invalid("gRPC close timeout must be within 1..=30000 milliseconds");
            }
            return new GrpcClientOptions(this);
        }
    }

    private static ClientException invalid(String message) {
        return new ClientException(ClientException.Kind.INVALID_REQUEST, message);
    }
}
