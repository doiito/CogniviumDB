package io.cogniviumdb;

import org.apache.hc.core5.concurrent.FutureCallback;

interface GrpcTransport {
    GrpcExchange execute(GrpcPreparedRequest request, GrpcResponseConsumer consumer,
                         FutureCallback<Void> callback) throws ClientException;

    boolean close(GrpcTransportClose mode, int timeoutMillis);
}
