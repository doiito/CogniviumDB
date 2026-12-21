package io.cogniviumdb;

import java.util.Optional;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;

public final class GrpcPageStream implements AutoCloseable {
    private final GrpcQueryClient client;
    private final GrpcResponseConsumer consumer;
    private final long deadlineNanos;
    private final AtomicBoolean receiving = new AtomicBoolean();
    private final AtomicBoolean closeRequested = new AtomicBoolean();
    private final AtomicBoolean terminated = new AtomicBoolean();

    private volatile GrpcExchange exchange;
    private volatile ScheduledFuture<?> deadlineTask;

    GrpcPageStream(GrpcQueryClient client, GrpcResponseConsumer consumer,
                   int timeoutMillis) {
        this.client = client;
        this.consumer = consumer;
        this.deadlineNanos = System.nanoTime() + timeoutMillis * 1000000L;
    }

    public Optional<QueryPage> receive() throws ClientException, GrpcServerException {
        if (!receiving.compareAndSet(false, true)) {
            throw new ClientException(ClientException.Kind.INVALID_REQUEST,
                    "gRPC page stream has one active receiver");
        }
        try {
            QueryPage page;
            try {
                page = consumer.takePage(remainingMillis());
            } catch (ClientException error) {
                abortFor(error);
                throw error;
            } catch (GrpcServerException error) {
                requestCancel();
                throw error;
            }
            if (page == null) {
                closeRequested.set(true);
                exchangeTerminated(null);
                return Optional.empty();
            }
            return Optional.of(page);
        } finally {
            receiving.set(false);
        }
    }

    @Override
    public void close() {
        if (closeRequested.compareAndSet(false, true)) {
            cancelDeadlineTask();
            consumer.cancel(cancelled());
            requestCancel();
        }
    }

    void awaitInitial() throws ClientException, GrpcServerException {
        consumer.awaitInitial(remainingMillis());
    }

    void setExchange(GrpcExchange value) {
        exchange = value;
        if (closeRequested.get() || terminated.get()) { value.cancel(); }
    }

    void setDeadlineTask(ScheduledFuture<?> value) {
        deadlineTask = value;
        if (closeRequested.get() || terminated.get()) { value.cancel(false); }
    }

    void deadlineExpired() {
        if (closeRequested.compareAndSet(false, true)) {
            ClientException timeout = new ClientException(ClientException.Kind.TIMEOUT,
                    "gRPC query request deadline expired");
            consumer.cancel(timeout);
            requestCancel();
        }
    }

    void exchangeTerminated(Exception failure) {
        if (terminated.compareAndSet(false, true)) {
            if (failure != null) { consumer.failed(failure); }
            cancelDeadlineTask();
        }
        // A receiver observing validated EOF must synchronously return its slot,
        // even if the transport callback won the terminal-state transition.
        client.release(this);
    }

    void startFailed(ClientException failure) {
        closeRequested.set(true);
        terminated.set(true);
        consumer.failed(failure);
        cancelDeadlineTask();
    }

    private int remainingMillis() throws ClientException {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0) {
            deadlineExpired();
            throw new ClientException(ClientException.Kind.TIMEOUT,
                    "gRPC query request deadline expired");
        }
        long rounded = (remaining + 999999L) / 1000000L;
        return (int) Math.min((long) ClientConfig.MAX_TIMEOUT_MILLIS, rounded);
    }

    private void abortFor(ClientException failure) {
        if (closeRequested.compareAndSet(false, true)) {
            consumer.cancel(failure);
            requestCancel();
        }
    }

    private void requestCancel() {
        GrpcExchange current = exchange;
        if (current != null) { current.cancel(); }
    }

    private void cancelDeadlineTask() {
        ScheduledFuture<?> current = deadlineTask;
        if (current != null) { current.cancel(false); }
    }

    private static ClientException cancelled() {
        return new ClientException(ClientException.Kind.CANCELLED,
                "gRPC query request was cancelled");
    }
}
