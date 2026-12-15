package io.cogniviumdb;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.Set;
import org.apache.hc.core5.http.nio.AsyncEntityProducer;
import org.apache.hc.core5.http.nio.DataStreamChannel;

final class GrpcRequestEntityProducer implements AsyncEntityProducer {
    private final byte[] content;
    private final ByteBuffer buffer;
    private boolean ended;
    private boolean released;

    GrpcRequestEntityProducer(byte[] value) throws ClientException {
        if (value == null || value.length < 6
                || value.length > ClientConfig.MAX_MESSAGE_BYTES) {
            throw new ClientException(ClientException.Kind.INVALID_REQUEST,
                    "gRPC request frame is invalid");
        }
        content = value.clone();
        buffer = ByteBuffer.wrap(content);
    }

    @Override
    public synchronized boolean isRepeatable() { return false; }

    @Override
    public String getContentType() { return "application/grpc+proto"; }

    @Override
    public synchronized long getContentLength() { return content.length; }

    @Override
    public String getContentEncoding() { return null; }

    @Override
    public boolean isChunked() { return false; }

    @Override
    public Set<String> getTrailerNames() { return Collections.emptySet(); }

    @Override
    public synchronized int available() {
        if (released || ended) { return 0; }
        return Math.max(1, buffer.remaining());
    }

    @Override
    public synchronized void produce(DataStreamChannel channel) throws IOException {
        if (released || ended) { return; }
        if (buffer.hasRemaining()) {
            int written = channel.write(buffer);
            if (buffer.hasRemaining()) {
                channel.requestOutput();
                return;
            }
        }
        channel.endStream();
        ended = true;
    }

    @Override
    public void failed(Exception cause) { releaseResources(); }

    @Override
    public synchronized void releaseResources() {
        if (released) { return; }
        released = true;
        java.util.Arrays.fill(content, (byte) 0);
        buffer.position(buffer.limit());
    }
}
