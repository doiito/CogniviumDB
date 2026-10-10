package io.cogniviumdb;

import java.io.IOException;
import java.net.InetAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

/** Shared bounded workers and per-exchange socket ownership; no per-request thread. */
final class TransportDeadline implements AutoCloseable {
    private static final AtomicInteger THREAD_ID = new AtomicInteger();
    private static final ThreadFactory DAEMON = new ThreadFactory() {
        @Override public Thread newThread(Runnable job) {
            Thread thread = new Thread(job, "cognivium-http-" + THREAD_ID.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    };
    private static final ScheduledThreadPoolExecutor TIMER = timer();
    private static final ThreadPoolExecutor DNS = new ThreadPoolExecutor(2, 2, 30L, TimeUnit.SECONDS,
            new ArrayBlockingQueue<Runnable>(64), DAEMON, new ThreadPoolExecutor.AbortPolicy());
    private final long deadlineNanos;
    private final ScheduledFuture<?> watchdog;
    private Socket socket;
    private Future<?> pending;
    private int state; // 0 active, 1 finished, 2 expired, 3 cancelled

    TransportDeadline(long deadlineNanos) throws SocketTimeoutException {
        this.deadlineNanos = deadlineNanos;
        remainingMillis(deadlineNanos);
        watchdog = TIMER.schedule(new Runnable() {
            @Override public void run() { expire(); }
        }, Math.max(1L, deadlineNanos - System.nanoTime()), TimeUnit.NANOSECONDS);
    }

    private static ScheduledThreadPoolExecutor timer() {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, DAEMON);
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    synchronized void attach(Socket value) throws IOException {
        if (state != 0) {
            closeSocket(value);
            checkActive();
        }
        socket = value;
        value.setSoTimeout(remainingMillis(deadlineNanos));
    }

    synchronized void beforeRead() throws IOException {
        checkActive();
        socket.setSoTimeout(remainingMillis(deadlineNanos));
    }

    synchronized boolean expired() { return state == 2 || deadlineNanos - System.nanoTime() <= 0L; }

    /** Called before handing a socket to the idle pool; prevents a stale watchdog closing it. */
    synchronized void finish() throws IOException {
        checkActive();
        remainingMillis(deadlineNanos);
        state = 1;
        socket = null;
        watchdog.cancel(false);
    }

    private synchronized void expire() {
        if (state == 0) {
            state = 2;
            if (pending != null) { pending.cancel(true); }
            closeSocket(socket);
        }
    }

    synchronized void cancel() {
        if (state == 0) {
            state = 3;
            if (pending != null) { pending.cancel(true); }
            closeSocket(socket);
        }
        watchdog.cancel(false);
    }

    private void checkActive() throws IOException {
        if (state == 2) { throw timeout(); }
        if (state != 0) { throw new IOException("HTTP exchange is closed"); }
    }

    @Override public synchronized void close() {
        if (state == 0) { state = 1; }
        watchdog.cancel(false);
        if (pending != null) { pending.cancel(true); pending = null; }
        socket = null;
    }

    InetAddress resolve(final String host) throws IOException {
        final Future<InetAddress> lookup;
        try {
            lookup = DNS.submit(new Callable<InetAddress>() {
                @Override public InetAddress call() throws IOException { return InetAddress.getByName(host); }
            });
        } catch (RejectedExecutionException full) {
            throw new IOException("bounded DNS resolver is busy", full);
        }
        try {
            synchronized (this) { checkActive(); pending = lookup; }
            return lookup.get(remainingMillis(deadlineNanos), TimeUnit.MILLISECONDS);
        } catch (TimeoutException exceeded) {
            throw timeout();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("DNS resolution interrupted", interrupted);
        } catch (CancellationException cancelled) {
            if (expired()) { throw timeout(); }
            throw new IOException("DNS resolution cancelled", cancelled);
        } catch (ExecutionException failed) {
            throw new IOException("DNS resolution failed", failed.getCause());
        } finally {
            synchronized (this) { if (pending == lookup) { pending = null; } }
            lookup.cancel(true);
            if (lookup instanceof Runnable) { DNS.remove((Runnable) lookup); }
        }
    }

    static int remainingMillis(long deadlineNanos) throws SocketTimeoutException {
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0L) { throw timeout(); }
        return (int) Math.min(Integer.MAX_VALUE, Math.max(1L, (remaining + 999999L) / 1000000L));
    }

    static SocketTimeoutException timeout() { return new SocketTimeoutException("request deadline exceeded"); }

    static void closeSocket(Socket socket) {
        if (socket != null) {
            try { socket.shutdownInput(); } catch (IOException ignored) { /* May be unconnected. */ }
            try { socket.shutdownOutput(); } catch (IOException ignored) { /* Abort, never flush TLS close-notify. */ }
            try { socket.close(); } catch (IOException ignored) { /* Best effort, never retry. */ }
        }
    }
}
