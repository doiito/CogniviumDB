package io.cogniviumdb;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.HttpVersion;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.impl.BasicEntityDetails;
import org.apache.hc.core5.http.message.BasicHttpResponse;
import org.apache.hc.core5.http.message.BasicHeader;
import org.apache.hc.core5.http.nio.CapacityChannel;
import org.apache.hc.core5.http.nio.DataStreamChannel;

public final class GrpcQueryClientTransportContractTest {
    private GrpcQueryClientTransportContractTest() {}

    public static void main(String[] arguments) throws Exception {
        requestProducerRetriesZeroWriteAndEndsExactlyOnce();
        completedStreamIsReleasedBeforeClientClose();
        observedEofReleasesSlotBeforeDelayedTransportCallback();
        activeLimitCancellationAndReplacementAreOwned();
        deadlineAndClientCloseAreBounded();
        System.out.println("JAVA GRPC QUERY CLIENT TRANSPORT PASS");
    }

    private static void completedStreamIsReleasedBeforeClientClose() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        GrpcQueryClient client = new GrpcQueryClient(config(),
                GrpcClientOptions.builder().maxConcurrentStreams(1).build(), transport);
        GrpcPageStream stream = client.streamPages(query(),
                GrpcStreamOptions.builder().build());
        transport.completeLatest();
        require(stream != null, "completed stream created");
        client.close();
        require(transport.closeMode == GrpcTransportClose.IMMEDIATE,
                "completed stream client close");
    }

    private static void observedEofReleasesSlotBeforeDelayedTransportCallback() throws Exception {
        FakeTransport transport = new FakeTransport(false, true);
        GrpcQueryClient client = new GrpcQueryClient(config(),
                GrpcClientOptions.builder().maxConcurrentStreams(1).build(), transport);
        GrpcPageStream first = client.streamPages(query(), GrpcStreamOptions.builder().build());
        FutureCallback<Void> delayed = transport.latestCallback;
        try {
            transport.finishLatestResponse();
            Optional<QueryPage> page = first.receive();
            require(page.isPresent() && page.get().isComplete(), "complete page received");
            require(!first.receive().isPresent(), "validated EOF observed");
            // The transport callback for the first stream is still delayed here.
            GrpcPageStream replacement = client.streamPages(query(),
                    GrpcStreamOptions.builder().build());
            delayed.completed(null);
            try {
                GrpcPageStream extra = client.streamPages(query(),
                        GrpcStreamOptions.builder().build());
                extra.close();
                throw new AssertionError("delayed callback released the replacement slot");
            } catch (ClientException expected) {
                require(expected.getKind() == ClientException.Kind.INVALID_REQUEST,
                        "replacement retains its own slot");
            }
            replacement.close();
        } finally {
            delayed.completed(null);
            client.close();
        }
    }

    private static void requestProducerRetriesZeroWriteAndEndsExactlyOnce() throws Exception {
        GrpcRequestEntityProducer producer = new GrpcRequestEntityProducer(
                new byte[] {0, 0, 0, 0, 1, 1});
        RecordingDataChannel channel = new RecordingDataChannel();
        require(!producer.isRepeatable() && producer.available() == 6
                && producer.getContentLength() == 6, "request producer metadata");
        producer.produce(channel);
        require(channel.outputRequests == 1 && !channel.ended
                && producer.available() == 6, "zero write must request output");
        producer.produce(channel);
        require(channel.ended && producer.available() == 0
                && channel.written == 6, "request body and END_STREAM");
        producer.produce(channel);
        require(channel.endCalls == 1, "END_STREAM exactly once");
        producer.releaseResources();
        producer.releaseResources();
    }

    private static void activeLimitCancellationAndReplacementAreOwned() throws Exception {
        FakeTransport transport = new FakeTransport(false);
        GrpcQueryClient client = new GrpcQueryClient(config(),
                GrpcClientOptions.builder().maxConcurrentStreams(1).build(), transport);
        GrpcPageStream first = client.streamPages(query(), GrpcStreamOptions.builder().build());
        require(transport.executions == 1, "first execution");
        try {
            client.streamPages(query(), GrpcStreamOptions.builder().build());
            throw new AssertionError("active stream limit not enforced");
        } catch (ClientException expected) {
            require(expected.getKind() == ClientException.Kind.INVALID_REQUEST,
                    "active limit classification");
        }
        first.close();
        GrpcPageStream replacement = client.streamPages(query(),
                GrpcStreamOptions.builder().build());
        require(transport.executions == 2, "replacement execution");
        replacement.close();
        client.close();
        require(transport.closeMode == GrpcTransportClose.IMMEDIATE,
                "drained client close");
        try {
            client.streamPages(query(), GrpcStreamOptions.builder().build());
            throw new AssertionError("closed client accepted a stream");
        } catch (ClientException expected) {
            require(expected.getKind() == ClientException.Kind.TRANSPORT,
                    "closed client classification");
        }
    }

    private static void deadlineAndClientCloseAreBounded() throws Exception {
        FakeTransport deadlineTransport = new FakeTransport(false);
        GrpcQueryClient deadlineClient = new GrpcQueryClient(config(),
                GrpcClientOptions.builder().build(), deadlineTransport);
        GrpcPageStream stream = deadlineClient.streamPages(query(),
                GrpcStreamOptions.builder().timeoutMillis(5).build());
        Thread.sleep(25L);
        try {
            Optional<QueryPage> ignored = stream.receive();
            throw new AssertionError("deadline stream returned " + ignored);
        } catch (ClientException expected) {
            require(expected.getKind() == ClientException.Kind.TIMEOUT,
                    "deadline classification");
        }
        deadlineClient.close();

        FakeTransport blocked = new FakeTransport(true);
        GrpcQueryClient blockedClient = new GrpcQueryClient(config(),
                GrpcClientOptions.builder().closeTimeoutMillis(5).build(), blocked);
        blockedClient.streamPages(query(), GrpcStreamOptions.builder().build());
        long started = System.nanoTime();
        try {
            blockedClient.close();
            throw new AssertionError("blocked close succeeded");
        } catch (ClientException expected) {
            long elapsedMillis = (System.nanoTime() - started) / 1000000L;
            require(expected.getKind() == ClientException.Kind.TIMEOUT && elapsedMillis < 1000,
                    "bounded close classification or duration");
        }
        require(blocked.closeMode == GrpcTransportClose.IMMEDIATE,
                "timed out client close");
    }

    private static ClientConfig config() throws Exception {
        return ClientConfig.builder("https://db.example:8443", "secret-token")
                .requestTimeoutMillis(30000).build();
    }

    private static Map<String, Object> query() {
        LinkedHashMap<String, Object> query = new LinkedHashMap<String, Object>();
        query.put("cypher", "RETURN 1");
        return query;
    }

    private static void require(boolean value, String message) {
        if (!value) { throw new AssertionError(message); }
    }

    private static final class FakeTransport implements GrpcTransport {
        private final boolean silentCancel;
        private final boolean delayCompletion;
        private int executions;
        private GrpcTransportClose closeMode;
        private FutureCallback<Void> latestCallback;
        private GrpcResponseConsumer latestConsumer;

        FakeTransport(boolean silentCancel) { this(silentCancel, false); }

        FakeTransport(boolean silentCancel, boolean delayCompletion) {
            this.silentCancel = silentCancel;
            this.delayCompletion = delayCompletion;
        }

        @Override
        public GrpcExchange execute(GrpcPreparedRequest request,
                                    GrpcResponseConsumer consumer,
                                    FutureCallback<Void> callback) throws ClientException {
            executions++;
            latestCallback = callback;
            latestConsumer = consumer;
            FutureCallback<Void> delivered = callback;
            if (delayCompletion) {
                delivered = new FutureCallback<Void>() {
                    @Override public void completed(Void result) {
                        // The test delivers this callback after observing EOF.
                    }
                    @Override public void failed(Exception error) { callback.failed(error); }
                    @Override public void cancelled() { callback.cancelled(); }
                };
            }
            BasicHttpResponse response = new BasicHttpResponse(200);
            response.setVersion(HttpVersion.HTTP_2);
            response.addHeader("content-type", "application/grpc+proto");
            try {
                consumer.consumeResponse(response,
                        new BasicEntityDetails(-1, ContentType.APPLICATION_OCTET_STREAM),
                        null, delivered);
            } catch (java.io.IOException error) {
                throw new ClientException(ClientException.Kind.TRANSPORT,
                        "fake transport failed", error);
            }
            return new FakeExchange(consumer, callback, silentCancel);
        }

        void completeLatest() {
            latestCallback.completed(null);
        }

        void finishLatestResponse() throws Exception {
            byte[] body = "{\"rows\":[],\"continuation\":null,\"complete\":true}"
                    .getBytes(StandardCharsets.UTF_8);
            byte[] message = new byte[body.length + 2];
            message[0] = 0x0a;
            message[1] = (byte) body.length;
            System.arraycopy(body, 0, message, 2, body.length);
            byte[] frame = GrpcCodec.frame(message);
            latestConsumer.updateCapacity(new CapacityChannel() {
                @Override public void update(int increment) { }
            });
            latestConsumer.consume(ByteBuffer.wrap(frame, 0, 5));
            latestConsumer.consume(ByteBuffer.wrap(frame, 5, frame.length - 5));
            latestConsumer.streamEnd(Collections.singletonList(
                    new BasicHeader("grpc-status", "0")));
        }

        @Override
        public boolean close(GrpcTransportClose mode, int timeoutMillis) {
            closeMode = mode;
            return true;
        }
    }

    private static final class FakeExchange implements GrpcExchange {
        private final GrpcResponseConsumer consumer;
        private final FutureCallback<Void> callback;
        private final boolean silent;
        private boolean cancelled;

        FakeExchange(GrpcResponseConsumer consumer, FutureCallback<Void> callback,
                     boolean silent) {
            this.consumer = consumer;
            this.callback = callback;
            this.silent = silent;
        }

        @Override
        public synchronized void cancel() {
            if (cancelled) { return; }
            cancelled = true;
            if (!silent) {
                consumer.failed(new ClientException(ClientException.Kind.CANCELLED,
                        "gRPC query request was cancelled"));
                callback.cancelled();
            }
        }
    }

    private static final class RecordingDataChannel implements DataStreamChannel {
        private boolean first = true;
        private boolean ended;
        private int outputRequests;
        private int written;
        private int endCalls;

        @Override
        public void requestOutput() { outputRequests++; }

        @Override
        public int write(ByteBuffer source) {
            if (first) {
                first = false;
                return 0;
            }
            int count = source.remaining();
            source.position(source.limit());
            written += count;
            return count;
        }

        @Override
        public void endStream(java.util.List<? extends org.apache.hc.core5.http.Header> trailers) {
            endStream();
        }

        @Override
        public void endStream() {
            ended = true;
            endCalls++;
        }
    }
}
