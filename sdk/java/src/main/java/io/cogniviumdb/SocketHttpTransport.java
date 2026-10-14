package io.cogniviumdb;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.util.ArrayDeque;
import java.util.HashSet;
import java.util.Set;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SNIServerName;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import java.util.Collections;

/** Single-origin HTTP/1.1, at most eight idle sockets; active concurrency is not reduced. */
final class SocketHttpTransport implements HttpTransport {
    private static final long IDLE_TTL_NANOS = 60000000000L;
    private final URI origin;
    private final SSLSocketFactory tlsFactory;
    private final String serverName;
    private final ArrayDeque<Connection> idle = new ArrayDeque<Connection>();
    private final Set<Socket> active = new HashSet<Socket>();
    private final Set<TransportDeadline> guards = new HashSet<TransportDeadline>();
    private boolean closed;

    SocketHttpTransport(ClientConfig config) {
        this.origin = config.baseUri();
        tlsFactory = config.tls().factory();
        serverName = config.tls().serverName();
    }

    @Override public TransportResponse exchange(TransportRequest request) throws IOException, ClientException {
        if (!origin.equals(request.origin())) { throw Http1Codec.protocol(); }
        TransportDeadline guard = new TransportDeadline(request.deadlineNanos());
        Connection connection = null;
        boolean released = false;
        try {
            synchronized (this) {
                if (closed) { throw new IOException("transport is closed"); }
                guards.add(guard);
            }
            connection = acquire();
            if (connection == null) { connection = connect(request, guard); }
            else {
                guard.attach(connection.raw);
                if (connection.socket != connection.raw) { guard.attach(connection.socket); }
            }
            Http1Codec.write(connection.socket.getOutputStream(), request);
            Http1Codec.Result result = new Http1Codec(connection.input, guard).read(request.maxResponseBytes());
            guard.finish();
            release(connection, result.reusable);
            released = true;
            return result.response;
        } catch (IOException failure) {
            if (guard.expired()) { throw TransportDeadline.timeout(); }
            throw failure;
        } finally {
            guard.close();
            synchronized (this) { guards.remove(guard); }
            if (connection != null && !released) { release(connection, false); }
        }
    }

    private Connection connect(TransportRequest request, TransportDeadline guard) throws IOException {
        final Socket raw = new Socket();
        Socket socket = raw;
        register(raw);
        boolean completed = false;
        try {
            guard.attach(socket);
            socket.connect(new InetSocketAddress(guard.resolve(host()), port()),
                    Math.min(request.connectTimeoutMillis(), TransportDeadline.remainingMillis(request.deadlineNanos())));
            socket.setTcpNoDelay(true);
            if (secure()) {
                SSLSocket tls = (SSLSocket) tlsFactory.createSocket(socket, host(), port(), true);
                socket = tls;
                guard.attach(tls);
                SSLParameters parameters = tls.getSSLParameters();
                parameters.setEndpointIdentificationAlgorithm("HTTPS");
                String tlsName = serverName == null ? host() : serverName;
                if (tlsName.indexOf(':') < 0 && !tlsName.matches("[0-9.]+")) {
                    parameters.setServerNames(Collections.<SNIServerName>singletonList(new SNIHostName(tlsName)));
                }
                tls.setSSLParameters(parameters);
                tls.startHandshake();
            }
            Connection value = new Connection(raw, socket);
            completed = true;
            return value;
        } finally {
            if (!completed) {
                synchronized (this) { active.remove(raw); }
                TransportDeadline.closeSocket(raw);
                if (socket != raw) { TransportDeadline.closeSocket(socket); }
            }
        }
    }

    private synchronized void register(Socket socket) throws IOException {
        if (closed) { TransportDeadline.closeSocket(socket); throw new IOException("transport is closed"); }
        active.add(socket);
    }

    private synchronized Connection acquire() throws IOException {
        if (closed) { throw new IOException("transport is closed"); }
        while (!idle.isEmpty()) {
            Connection value = idle.removeLast();
            if (value.socket.isClosed() || System.nanoTime() - value.lastUsed >= IDLE_TTL_NANOS) {
                value.close();
            } else {
                active.add(value.raw);
                return value;
            }
        }
        return null;
    }

    private synchronized void release(Connection value, boolean reusable) {
        active.remove(value.raw);
        if (!closed && reusable && !value.socket.isClosed() && idle.size() < 8) {
            value.lastUsed = System.nanoTime();
            idle.addLast(value);
        } else { value.close(); }
    }

    @Override public synchronized void close() {
        if (closed) { return; }
        closed = true;
        for (TransportDeadline guard : guards) { guard.cancel(); }
        for (Connection value : idle) { value.close(); }
        for (Socket socket : active) { TransportDeadline.closeSocket(socket); }
        idle.clear();
        active.clear();
    }

    private boolean secure() { return "https".equalsIgnoreCase(origin.getScheme()); }
    private int port() { return origin.getPort() < 0 ? (secure() ? 443 : 80) : origin.getPort(); }
    private String host() {
        String value = origin.getHost();
        return value.startsWith("[") ? value.substring(1, value.length() - 1) : value;
    }

    private static final class Connection {
        final Socket raw;
        final Socket socket;
        final BufferedInputStream input;
        long lastUsed;
        Connection(Socket raw, Socket socket) throws IOException {
            this.raw = raw;
            this.socket = socket;
            input = new BufferedInputStream(socket.getInputStream(), 8192);
        }
        void close() {
            TransportDeadline.closeSocket(raw);
            if (socket != raw) { TransportDeadline.closeSocket(socket); }
        }
    }
}
