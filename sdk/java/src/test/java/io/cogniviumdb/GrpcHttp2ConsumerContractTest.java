package io.cogniviumdb;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpVersion;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.impl.BasicEntityDetails;
import org.apache.hc.core5.http.message.BasicHeader;
import org.apache.hc.core5.http.message.BasicHttpResponse;
import org.apache.hc.core5.http.nio.CapacityChannel;

public final class GrpcHttp2ConsumerContractTest {
    private GrpcHttp2ConsumerContractTest() {}

    public static void main(String[] arguments) throws Exception {
        singlePageCapacityAndTerminalTrailersAreAuthenticated();
        cancelledStreamsDiscardOnlyPreviouslyGrantedData();
        trailersOnlyFailuresCompleteWithoutData();
        metadataAndServerFailuresAreStrictAndLowCardinality();
        System.out.println("JAVA GRPC HTTP2 CONSUMER PASS");
    }

    private static void cancelledStreamsDiscardOnlyPreviouslyGrantedData() throws Exception {
        byte[] first = frame("{\"rows\":[{\"value\":1}],\"continuation\":\"next\",\"complete\":false}");
        ClientException cancelled = new ClientException(ClientException.Kind.CANCELLED,
                "local cancellation");
        for (boolean headerOnly : new boolean[] {false, true}) {
            RecordingCapacity capacity = new RecordingCapacity();
            RecordingCallback callback = new RecordingCallback();
            GrpcResponseConsumer consumer = new GrpcResponseConsumer(4096, 8, 9, 8192);
            consumer.consumeResponse(response(),
                    new BasicEntityDetails(-1, ContentType.APPLICATION_OCTET_STREAM),
                    null, callback);
            consumer.updateCapacity(capacity);
            consumer.consume(ByteBuffer.wrap(first, 0, 5));
            ByteBuffer inFlight;
            if (headerOnly) {
                inFlight = ByteBuffer.wrap(first, 5, first.length - 5);
            } else {
                consumer.consume(ByteBuffer.wrap(first, 5, first.length - 5));
                require(consumer.takePage(1000) != null, "first page received");
                inFlight = ByteBuffer.wrap(first, 0, 5);
            }
            int grants = capacity.values.size();
            consumer.cancel(cancelled);
            consumer.consume(inFlight);
            require(!inFlight.hasRemaining(), "discard in-flight data after cancel");
            require(capacity.values.size() == grants, "cancel grants no more capacity");
            try {
                consumer.takePage(1000);
                throw new AssertionError("cancelled stream delivered a page");
            } catch (ClientException expected) {
                require(expected == cancelled, "local cancellation cause preserved");
            }
            try {
                consumer.consume(ByteBuffer.wrap(new byte[] {0}));
                throw new AssertionError("cancel accepted excess data");
            } catch (java.io.IOException expected) {
                require(expected.getCause() instanceof ClientException
                        && ((ClientException) expected.getCause()).getKind()
                                == ClientException.Kind.PROTOCOL,
                        "cancelled stream rejects data above its grant");
            }
            consumer.streamEnd(Collections.<Header>emptyList());
            require(callback.completed == 0 && callback.failed == cancelled,
                    "cancelled stream cannot succeed");
        }
        RecordingCallback callback = new RecordingCallback();
        GrpcResponseConsumer consumer = new GrpcResponseConsumer(4096, 8, 9, 8192);
        consumer.cancel(cancelled);
        consumer.consumeResponse(response(new BasicHeader("grpc-status", "14")),
                null, null, callback);
        require(callback.failed == cancelled, "cancel wins before terminal metadata arrives");
    }

    private static void trailersOnlyFailuresCompleteWithoutData() throws Exception {
        RecordingCallback unavailable = new RecordingCallback();
        GrpcResponseConsumer rejected = new GrpcResponseConsumer(4096, 8, 9, 8192);
        rejected.consumeResponse(response(new BasicHeader("grpc-status", "14")),
                null, null, unavailable);
        require(unavailable.failed instanceof GrpcServerException
                && ((GrpcServerException) unavailable.failed).getStatus()
                        == GrpcStatus.UNAVAILABLE,
                "trailers-only server rejection");
        try {
            rejected.awaitInitial(1000);
            throw new AssertionError("trailers-only rejection was accepted");
        } catch (GrpcServerException expected) {
            require(expected.getStatus() == GrpcStatus.UNAVAILABLE,
                    "trailers-only rejection classification");
        }

        RecordingCallback emptyOk = new RecordingCallback();
        GrpcResponseConsumer empty = new GrpcResponseConsumer(4096, 8, 9, 8192);
        empty.consumeResponse(response(new BasicHeader("grpc-status", "0")),
                null, null, emptyOk);
        require(emptyOk.failed instanceof ClientException
                && ((ClientException) emptyOk.failed).getKind()
                        == ClientException.Kind.PROTOCOL,
                "trailers-only success requires a complete page");
    }

    private static void singlePageCapacityAndTerminalTrailersAreAuthenticated() throws Exception {
        RecordingCapacity capacity = new RecordingCapacity();
        RecordingCallback callback = new RecordingCallback();
        GrpcResponseConsumer consumer = new GrpcResponseConsumer(4096, 8, 9, 8192);
        BasicHttpResponse response = response();
        consumer.consumeResponse(response,
                new BasicEntityDetails(-1, ContentType.APPLICATION_OCTET_STREAM),
                null, callback);
        consumer.updateCapacity(capacity);
        require(capacity.values.isEmpty(),
                "initial HTTP/2 window is exactly one frame header");

        byte[] first = frame("{\"rows\":[{\"value\":1}],\"continuation\":\"next\",\"complete\":false}");
        consumer.consume(ByteBuffer.wrap(first, 0, 5));
        require(capacity.values.equals(Arrays.asList(
                Integer.valueOf(first.length - 5))), "first message demand");
        consumer.consume(ByteBuffer.wrap(first, 5, first.length - 5));
        require(capacity.values.size() == 1, "no prefetch before receive");
        QueryPage firstPage = consumer.takePage(1000);
        require(firstPage != null && !firstPage.isComplete()
                && "next".equals(firstPage.getContinuation()), "first page");
        require(capacity.values.equals(Arrays.asList(
                Integer.valueOf(first.length - 5), Integer.valueOf(5))),
                "next header only after receive");

        byte[] second = frame("{\"rows\":[],\"continuation\":null,\"complete\":true}");
        consumer.consume(ByteBuffer.wrap(second, 0, 5));
        consumer.consume(ByteBuffer.wrap(second, 5, second.length - 5));
        require(capacity.values.get(2).intValue() == second.length - 5
                && capacity.values.size() == 3, "second message bounded demand");
        List<Header> trailers = Collections.<Header>singletonList(
                new BasicHeader("grpc-status", "0"));
        consumer.streamEnd(trailers);
        require(callback.completed == 1 && callback.failed == null, "successful terminal callback");
        QueryPage secondPage = consumer.takePage(1000);
        require(secondPage != null && secondPage.isComplete(), "complete page");
        require(consumer.takePage(1000) == null, "terminal end of stream");
    }

    private static void metadataAndServerFailuresAreStrictAndLowCardinality() throws Exception {
        List<Header> unavailable = Arrays.<Header>asList(
                new BasicHeader("grpc-status", "14"),
                new BasicHeader("grpc-message", "internal-secret-diagnostic"));
        Exception terminal = GrpcMetadata.terminal(Collections.<Header>emptyList(), unavailable);
        require(terminal instanceof GrpcServerException
                && ((GrpcServerException) terminal).getStatus() == GrpcStatus.UNAVAILABLE
                && !terminal.toString().contains("secret"), "unavailable secrecy");
        List<Header> exhausted = Arrays.<Header>asList(
                new BasicHeader("grpc-status", "8"),
                new BasicHeader("grpc-message", "QUERY_RESULT_MEMORY"));
        terminal = GrpcMetadata.terminal(Collections.<Header>emptyList(), exhausted);
        require(terminal instanceof GrpcServerException
                && "QUERY_RESULT_MEMORY".equals(
                        ((GrpcServerException) terminal).getResourceCode()), "resource allowlist");
        rejectTerminal(Arrays.<Header>asList(new BasicHeader("grpc-status", "00")));
        rejectTerminal(Arrays.<Header>asList(new BasicHeader("grpc-status", "0"),
                new BasicHeader("grpc-status", "0")));
        rejectInitial(new BasicHeader("content-type", "application/json"));
        rejectInitial(new BasicHeader("grpc-encoding", "gzip"));
    }

    private static BasicHttpResponse response(Header... extra) {
        BasicHttpResponse response = new BasicHttpResponse(200);
        response.setVersion(HttpVersion.HTTP_2);
        response.addHeader("content-type", "application/grpc+proto");
        for (Header header : extra) { response.addHeader(header); }
        return response;
    }

    private static void rejectTerminal(List<Header> trailers) throws Exception {
        try {
            Exception failure = GrpcMetadata.terminal(Collections.<Header>emptyList(), trailers);
            require(failure instanceof ClientException
                    && ((ClientException) failure).getKind() == ClientException.Kind.PROTOCOL,
                    "terminal protocol classification");
        } catch (ClientException expected) {
            require(expected.getKind() == ClientException.Kind.PROTOCOL,
                    "terminal protocol classification");
        }
    }

    private static void rejectInitial(Header header) throws Exception {
        try {
            GrpcMetadata.validateInitial(response(header));
            throw new AssertionError("invalid initial metadata accepted");
        } catch (ClientException expected) {
            require(expected.getKind() == ClientException.Kind.PROTOCOL,
                    "initial protocol classification");
        }
    }

    private static byte[] frame(String json) throws Exception {
        byte[] body = json.getBytes(StandardCharsets.UTF_8);
        require(body.length < 128, "test JSON uses one-byte protobuf length");
        byte[] message = new byte[body.length + 2];
        message[0] = 0x0a;
        message[1] = (byte) body.length;
        System.arraycopy(body, 0, message, 2, body.length);
        return GrpcCodec.frame(message);
    }

    private static void require(boolean value, String message) {
        if (!value) { throw new AssertionError(message); }
    }

    private static final class RecordingCapacity implements CapacityChannel {
        private final List<Integer> values = new ArrayList<Integer>();

        @Override
        public void update(int increment) {
            values.add(Integer.valueOf(increment));
        }
    }

    private static final class RecordingCallback implements FutureCallback<Void> {
        private int completed;
        private Exception failed;

        @Override
        public void completed(Void result) { completed++; }

        @Override
        public void failed(Exception failure) { failed = failure; }

        @Override
        public void cancelled() { failed = new IllegalStateException("cancelled"); }
    }
}
