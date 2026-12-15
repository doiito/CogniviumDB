package io.cogniviumdb;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.hc.core5.concurrent.FutureCallback;

public final class GrpcQueryClient implements AutoCloseable {
    private final ClientConfig config;
    private final GrpcClientOptions options;
    private final GrpcTransport transport;
    private final ScheduledThreadPoolExecutor deadlines;
    private final Set<GrpcPageStream> active = new HashSet<GrpcPageStream>();
    private final AtomicBoolean closeStarted = new AtomicBoolean();
    private final CountDownLatch closeDone = new CountDownLatch(1);

    private boolean closed;
    private ClientException closeError;

    public GrpcQueryClient(ClientConfig config, GrpcClientOptions options)
            throws ClientException {
        this(config, options, productionTransport(config, options));
    }

    GrpcQueryClient(ClientConfig config, GrpcClientOptions options,
                    GrpcTransport transport) throws ClientException {
        if (config == null || options == null || transport == null) {
            throw new ClientException(ClientException.Kind.CONFIGURATION,
                    "gRPC client configuration is required");
        }
        this.config = config;
        this.options = options;
        this.transport = transport;
        this.deadlines = new ScheduledThreadPoolExecutor(1, new ThreadFactory() {
            @Override
            public Thread newThread(Runnable runnable) {
                Thread thread = new Thread(runnable, "cognivium-grpc-deadline");
                thread.setDaemon(true);
                return thread;
            }
        });
        deadlines.setRemoveOnCancelPolicy(true);
        deadlines.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
    }

    public GrpcPageStream streamPages(Map<String, Object> query,
                                      GrpcStreamOptions streamOptions)
            throws ClientException, GrpcServerException {
        synchronized (this) {
            ensureOpen();
        }
        GrpcPreparedRequest prepared = GrpcPreparedRequest.prepare(
                config, query, streamOptions);
        GrpcResponseConsumer consumer = new GrpcResponseConsumer(
                prepared.maximumPageBytes(), prepared.maximumPages(), prepared.maximumRows(),
                prepared.maximumStreamBytes());
        final GrpcPageStream stream = new GrpcPageStream(
                this, consumer, prepared.timeoutMillis());
        synchronized (this) {
            ensureOpen();
            if (active.size() >= options.getMaxConcurrentStreams()) {
                throw new ClientException(ClientException.Kind.INVALID_REQUEST,
                        "gRPC client concurrent stream limit reached");
            }
            active.add(stream);
        }
        boolean submitted = false;
        try {
            GrpcExchange exchange = transport.execute(prepared, consumer,
                    new FutureCallback<Void>() {
                        @Override
                        public void completed(Void result) {
                            stream.exchangeTerminated(null);
                        }

                        @Override
                        public void failed(Exception failure) {
                            stream.exchangeTerminated(failure);
                        }

                        @Override
                        public void cancelled() {
                            stream.exchangeTerminated(new ClientException(
                                    ClientException.Kind.CANCELLED,
                                    "gRPC query request was cancelled"));
                        }
                    });
            submitted = true;
            stream.setExchange(exchange);
            ScheduledFuture<?> deadline = deadlines.schedule(new Runnable() {
                @Override
                public void run() { stream.deadlineExpired(); }
            }, prepared.timeoutMillis(), TimeUnit.MILLISECONDS);
            stream.setDeadlineTask(deadline);
            stream.awaitInitial();
            return stream;
        } catch (ClientException error) {
            if (submitted) { stream.close(); }
            else {
                stream.startFailed(error);
                release(stream);
            }
            throw error;
        } catch (GrpcServerException error) {
            if (submitted) { stream.close(); }
            else {
                stream.startFailed(new ClientException(ClientException.Kind.PROTOCOL,
                        "gRPC response failed before stream initialization", error));
                release(stream);
            }
            throw error;
        } catch (RuntimeException error) {
            ClientException failure = new ClientException(ClientException.Kind.TRANSPORT,
                    "gRPC HTTP/2 transport failed", error);
            stream.startFailed(failure);
            release(stream);
            transport.close(GrpcTransportClose.IMMEDIATE, 1);
            throw failure;
        }
    }

    @Override
    public void close() throws ClientException {
        if (closeStarted.compareAndSet(false, true)) {
            try {
                closeOwned();
            } finally {
                closeDone.countDown();
            }
        }
        try {
            closeDone.await();
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new ClientException(ClientException.Kind.CANCELLED,
                    "gRPC client close was cancelled", error);
        }
        if (closeError != null) { throw closeError; }
    }

    synchronized void release(GrpcPageStream stream) {
        if (active.remove(stream)) {
            notifyAll();
        }
    }

    private void closeOwned() {
        long deadline = System.nanoTime() + options.getCloseTimeoutMillis() * 1000000L;
        List<GrpcPageStream> streams;
        synchronized (this) {
            closed = true;
            streams = new ArrayList<GrpcPageStream>(active);
        }
        for (GrpcPageStream stream : streams) { stream.close(); }
        boolean drained = waitForDrain(deadline);
        deadlines.shutdownNow();
        int remaining = remainingMillis(deadline);
        if (!drained) {
            transport.close(GrpcTransportClose.IMMEDIATE, 1);
            if (closeError == null) {
                closeError = new ClientException(ClientException.Kind.TIMEOUT,
                        "gRPC client close deadline expired");
            }
            return;
        }
        if (remaining <= 0) {
            transport.close(GrpcTransportClose.IMMEDIATE, 1);
            closeError = new ClientException(ClientException.Kind.TIMEOUT,
                    "gRPC client close deadline expired");
            return;
        }
        boolean transportClosed = transport.close(GrpcTransportClose.IMMEDIATE, remaining);
        if (!transportClosed) {
            closeError = new ClientException(ClientException.Kind.TIMEOUT,
                    "gRPC client close deadline expired");
        }
    }

    private synchronized boolean waitForDrain(long deadline) {
        while (!active.isEmpty()) {
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) { return false; }
            long millis = remaining / 1000000L;
            int nanos = (int) (remaining % 1000000L);
            try {
                wait(millis, nanos);
            } catch (InterruptedException error) {
                Thread.currentThread().interrupt();
                closeError = new ClientException(ClientException.Kind.CANCELLED,
                        "gRPC client close was cancelled", error);
                return false;
            }
        }
        return true;
    }

    private synchronized void ensureOpen() throws ClientException {
        if (closed) {
            throw new ClientException(ClientException.Kind.TRANSPORT,
                    "gRPC client is closed");
        }
    }

    private static int remainingMillis(long deadline) {
        long remaining = deadline - System.nanoTime();
        if (remaining <= 0) { return 0; }
        return (int) Math.max(1L, (remaining + 999999L) / 1000000L);
    }

    private static GrpcTransport productionTransport(ClientConfig config,
                                                     GrpcClientOptions options)
            throws ClientException {
        if (config == null || options == null) {
            throw new ClientException(ClientException.Kind.CONFIGURATION,
                    "gRPC client configuration is required");
        }
        URI uri = config.baseUri();
        ClientTls.Material tls = config.tls();
        if (!"https".equalsIgnoreCase(uri.getScheme()) || !tls.configured()
                || !tls.serverTrust()
                || !tls.clientIdentity() || tls.serverName() == null) {
            throw new ClientException(ClientException.Kind.CONFIGURATION,
                    "production gRPC requires CA, mutual TLS identity and server name");
        }
        return new HttpCoreGrpcTransport(config, options);
    }
}
