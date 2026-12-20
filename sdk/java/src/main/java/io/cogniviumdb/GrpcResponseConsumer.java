package io.cogniviumdb;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.List;
import org.apache.hc.core5.concurrent.FutureCallback;
import org.apache.hc.core5.http.EntityDetails;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpException;
import org.apache.hc.core5.http.HttpResponse;
import org.apache.hc.core5.http.nio.AsyncResponseConsumer;
import org.apache.hc.core5.http.nio.CapacityChannel;
import org.apache.hc.core5.http.protocol.HttpContext;

final class GrpcResponseConsumer implements AsyncResponseConsumer<Void> {
    private final int maximumPageBytes;
    private final int maximumPages;
    private final int maximumRows;
    private final int maximumStreamBytes;
    private final byte[] header = new byte[5];

    private List<Header> initial = Collections.emptyList();
    private FutureCallback<Void> callback;
    private CapacityChannel capacityChannel;
    // H2Config starts every stream with exactly one gRPC frame header of credit.
    // Five also keeps HttpCore's low-water mark positive, so it calls back with
    // the capacity channel after the peer exhausts the initial window.
    private int outstandingCapacity = 5;
    private int headerBytes;
    private byte[] message;
    private int messageBytes;
    private QueryPage pending;
    private Exception failure;
    private boolean initialReady;
    private boolean streamEnded;
    private boolean locallyCancelled;
    private boolean completeSeen;
    private int pages;
    private int rows;
    private long streamBytes;

    GrpcResponseConsumer(int maximumPageBytes, int maximumPages, int maximumRows,
                         int maximumStreamBytes) throws ClientException {
        if (maximumPageBytes < 1 || maximumPageBytes > ClientConfig.MAX_MESSAGE_BYTES
                || maximumPages < 1 || maximumPages > 10000
                || maximumRows < 1 || maximumRows > 10000000
                || maximumStreamBytes < 1
                || maximumStreamBytes > ClientConfig.MAX_MESSAGE_BYTES) {
            throw new ClientException(ClientException.Kind.INVALID_REQUEST,
                    "gRPC response boundaries are invalid");
        }
        this.maximumPageBytes = maximumPageBytes;
        this.maximumPages = maximumPages;
        this.maximumRows = maximumRows;
        this.maximumStreamBytes = maximumStreamBytes;
    }

    @Override
    public void consumeResponse(HttpResponse response, EntityDetails entityDetails,
                                HttpContext context, FutureCallback<Void> resultCallback)
            throws IOException {
        Exception trailersOnly = null;
        synchronized (this) {
            if (initialReady || resultCallback == null) {
                throw new IOException("gRPC response metadata state is invalid");
            }
            try {
                initial = GrpcMetadata.validateInitial(response);
                callback = resultCallback;
                initialReady = true;
                if (entityDetails == null) {
                    trailersOnly = GrpcMetadata.terminal(initial, null);
                    if (trailersOnly == null) {
                        trailersOnly = protocol(
                                "gRPC query stream ended without a complete page");
                    }
                    if (failure == null) { failure = trailersOnly; }
                    trailersOnly = failure;
                    streamEnded = true;
                }
                notifyAll();
            } catch (ClientException error) {
                recordFailure(error);
                throw new IOException("gRPC response metadata is invalid", error);
            }
        }
        if (trailersOnly != null) {
            resultCallback.failed(trailersOnly);
        }
    }

    @Override
    public void informationResponse(HttpResponse response, HttpContext context)
            throws HttpException {
        throw new HttpException("intermediate gRPC responses are not accepted");
    }

    @Override
    public synchronized void updateCapacity(CapacityChannel channel) throws IOException {
        if (channel == null) {
            throw new IOException("gRPC capacity channel is unavailable");
        }
        capacityChannel = channel;
        requestCapacity();
    }

    @Override
    public synchronized void consume(ByteBuffer source) throws IOException {
        if (source == null) { throw new IOException("gRPC data source is unavailable"); }
        try {
            if (locallyCancelled && !streamEnded) {
                // The peer can have sent DATA within the last granted window
                // before our HTTP/2 reset reaches it. Consume only that credit
                // without decoding a message or allowing any more delivery.
                int count = source.remaining();
                if (count > outstandingCapacity) {
                    throw protocol("gRPC transport exceeded the requested data capacity");
                }
                outstandingCapacity -= count;
                source.position(source.limit());
                return;
            }
            while (source.hasRemaining()) {
                if (failure != null || streamEnded || pending != null || completeSeen
                        || outstandingCapacity <= 0) {
                    throw protocol("gRPC transport exceeded the requested data capacity");
                }
                int needed = message == null ? 5 - headerBytes : message.length - messageBytes;
                int copied = Math.min(source.remaining(), needed);
                if (copied > outstandingCapacity) {
                    throw protocol("gRPC transport exceeded the requested data capacity");
                }
                if (message == null) {
                    source.get(header, headerBytes, copied);
                    headerBytes += copied;
                } else {
                    source.get(message, messageBytes, copied);
                    messageBytes += copied;
                }
                outstandingCapacity -= copied;
                if (message == null && headerBytes == 5) {
                    beginMessage();
                }
                if (message != null && messageBytes == message.length) {
                    finishMessage();
                }
                requestCapacity();
            }
        } catch (ClientException error) {
            recordFailure(error);
            throw new IOException("gRPC response data is invalid", error);
        }
    }

    @Override
    public void streamEnd(List<? extends Header> trailers) {
        FutureCallback<Void> resultCallback;
        Exception terminal;
        synchronized (this) {
            if (streamEnded) { return; }
            if (failure == null && (headerBytes != 0 || message != null)) {
                failure = protocol("gRPC response ended with a truncated frame");
            }
            if (failure == null) {
                try {
                    failure = GrpcMetadata.terminal(initial, trailers);
                } catch (ClientException error) {
                    failure = error;
                }
            }
            if (failure == null && (pages == 0 || !completeSeen)) {
                failure = protocol("gRPC query stream ended without a complete page");
            }
            streamEnded = true;
            terminal = failure;
            resultCallback = callback;
            notifyAll();
        }
        if (resultCallback != null) {
            if (terminal == null) { resultCallback.completed(null); }
            else { resultCallback.failed(terminal); }
        }
    }

    @Override
    public synchronized void failed(Exception cause) {
        if (failure == null) {
            Exception classified = classifiedCause(cause);
            failure = classified == null
                    ? new ClientException(ClientException.Kind.TRANSPORT,
                            "gRPC HTTP/2 transport failed", cause)
                    : classified;
        }
        notifyAll();
    }

    @Override
    public synchronized void releaseResources() {
        if (!streamEnded && failure == null) {
            failure = new ClientException(ClientException.Kind.CANCELLED,
                    "gRPC query request was cancelled");
        }
        notifyAll();
    }

    synchronized void awaitInitial(int timeoutMillis) throws ClientException,
            GrpcServerException {
        long deadline = deadline(timeoutMillis);
        while (!initialReady && failure == null) {
            waitForState(deadline);
        }
        throwFailure();
    }

    synchronized QueryPage takePage(int timeoutMillis) throws ClientException,
            GrpcServerException {
        long deadline = deadline(timeoutMillis);
        while (pending == null && failure == null && !streamEnded) {
            waitForState(deadline);
        }
        throwFailure();
        if (pending == null) { return null; }
        QueryPage output = pending;
        pending = null;
        try {
            requestCapacity();
        } catch (IOException error) {
            failed(error);
        }
        return output;
    }

    synchronized void cancel(ClientException cause) {
        if (!streamEnded) {
            locallyCancelled = true;
            if (failure == null) { failure = cause; }
            pending = null;
            message = null;
        }
        notifyAll();
    }

    private void beginMessage() throws ClientException {
        if (header[0] != 0) {
            throw protocol("compressed gRPC responses are not accepted");
        }
        long declared = ((long) (header[1] & 0xff) << 24)
                | ((long) (header[2] & 0xff) << 16)
                | ((long) (header[3] & 0xff) << 8) | (long) (header[4] & 0xff);
        if (declared < 1 || declared > maximumPageBytes + 10L) {
            throw new ClientException(ClientException.Kind.RESPONSE_TOO_LARGE,
                    "gRPC response exceeds its configured byte boundary");
        }
        message = new byte[(int) declared];
        messageBytes = 0;
    }

    private void finishMessage() throws ClientException {
        byte[] pageJson = GrpcCodec.decodePage(message, maximumPageBytes);
        if (streamBytes + pageJson.length > maximumStreamBytes) {
            throw new ClientException(ClientException.Kind.RESPONSE_TOO_LARGE,
                    "gRPC response exceeds its configured byte boundary");
        }
        if (pages + 1 > maximumPages) {
            throw new ClientException(ClientException.Kind.PROTOCOL,
                    "gRPC query stream exceeded max pages");
        }
        QueryPage page = GrpcJson.decodePage(pageJson, maximumPageBytes);
        if (rows + page.getRows().size() > maximumRows) {
            throw new ClientException(ClientException.Kind.PROTOCOL,
                    "gRPC query stream exceeded max rows");
        }
        pages++;
        rows += page.getRows().size();
        streamBytes += pageJson.length;
        completeSeen = page.isComplete();
        pending = page;
        message = null;
        messageBytes = 0;
        headerBytes = 0;
        notifyAll();
    }

    private void requestCapacity() throws IOException {
        if (capacityChannel == null || failure != null
                || streamEnded || pending != null || completeSeen) {
            return;
        }
        int required = message == null ? 5 - headerBytes : message.length - messageBytes;
        int increment = required - outstandingCapacity;
        if (increment > 0) {
            capacityChannel.update(increment);
            outstandingCapacity += increment;
        }
    }

    private void recordFailure(Exception cause) {
        if (failure == null) { failure = cause; }
        notifyAll();
    }

    private void waitForState(long deadline) throws ClientException {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) {
            throw new ClientException(ClientException.Kind.TIMEOUT,
                    "gRPC query request deadline expired");
        }
        long millis = remaining / 1000000L;
        int nanos = (int) (remaining % 1000000L);
        try {
            wait(millis, nanos);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new ClientException(ClientException.Kind.CANCELLED,
                    "gRPC query request was cancelled", error);
        }
    }

    private void throwFailure() throws ClientException, GrpcServerException {
        if (failure instanceof GrpcServerException) {
            throw (GrpcServerException) failure;
        }
        if (failure instanceof ClientException) {
            throw (ClientException) failure;
        }
        if (failure != null) {
            throw new ClientException(ClientException.Kind.TRANSPORT,
                    "gRPC HTTP/2 transport failed", failure);
        }
    }

    private static Exception classifiedCause(Throwable cause) {
        Throwable current = cause;
        for (int index = 0; current != null && index < 8; index++) {
            if (current instanceof ClientException || current instanceof GrpcServerException) {
                return (Exception) current;
            }
            current = current.getCause();
        }
        return null;
    }

    private static long deadline(int timeoutMillis) throws ClientException {
        if (timeoutMillis < 1 || timeoutMillis > ClientConfig.MAX_TIMEOUT_MILLIS) {
            throw new ClientException(ClientException.Kind.INVALID_REQUEST,
                    "gRPC receive timeout is invalid");
        }
        return System.nanoTime() + timeoutMillis * 1000000L;
    }

    private static ClientException protocol(String message) {
        return new ClientException(ClientException.Kind.PROTOCOL, message);
    }
}
