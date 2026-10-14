package io.cogniviumdb;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

final class TransportTestSupport {
    private TransportTestSupport() {}
    interface Action { void run() throws Exception; }
    interface Handler { void handle(Socket socket, int connection) throws Exception; }

    static void check(String name, Action action) throws Exception {
        action.run();
        System.out.println("PASS " + name);
    }
    static void equal(Object expected, Object actual) {
        if (!expected.equals(actual)) { throw new AssertionError("expected " + expected + ", got " + actual); }
    }
    static void rejects(ClientException.Kind kind, Action action) throws Exception {
        try { action.run(); throw new AssertionError("expected " + kind); }
        catch (ClientException failure) { equal(kind, failure.getKind()); }
    }
    static ClientConfig config(String origin) throws ClientException {
        return ClientConfig.builder(origin, "contract-token").allowInsecureLoopback(true)
                .requestTimeoutMillis(1000).build();
    }
    static byte[] bytes(String text) { return text.getBytes(StandardCharsets.UTF_8); }
    static String response(String framing, String body) {
        return "HTTP/1.1 200 OK\r\nX-Cognivium-Protocol-Version: 1\r\nContent-Type: application/json\r\n"
                + framing + "\r\n" + body;
    }
    static String error() {
        return "{\"code\":\"UNAUTHORIZED\",\"retryable\":false,\"message\":\"禁止\","
                + "\"trace_id\":\"original-trace\",\"details\":{\"kept\":\"original\"},\"future\":true}";
    }
    static String repeat(String value, int count) {
        StringBuilder result = new StringBuilder();
        for (int index = 0; index < count; index++) { result.append(value); }
        return result.toString();
    }
    static byte[] consumeRequest(Socket socket) throws Exception {
        InputStream input = socket.getInputStream();
        int length = 0;
        String line = line(input);
        if (line == null) { return null; }
        if (!line.contains(" HTTP/1.1")) { throw new AssertionError("invalid request line"); }
        int headerBytes = line.length();
        while (!(line = line(input)).isEmpty()) {
            headerBytes += line.length();
            if (headerBytes > 64 * 1024) { throw new AssertionError("oversized request head"); }
            if (line.startsWith("Content-Length: ")) { length = Integer.parseInt(line.substring(16)); }
        }
        if (length < 0 || length > 16777216) { throw new AssertionError("fixture body limit"); }
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        byte[] buffer = new byte[8192];
        while (length > 0) {
            int read = input.read(buffer, 0, Math.min(length, buffer.length));
            if (read < 0) { throw new IOException("incomplete fixture request"); }
            body.write(buffer, 0, read);
            length -= read;
        }
        return body.toByteArray();
    }
    private static String line(InputStream input) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        while (true) {
            int value = input.read();
            if (value < 0) {
                if (bytes.size() == 0) { return null; }
                throw new IOException("incomplete fixture head");
            }
            if (value == '\r') {
                if (input.read() != '\n') { throw new IOException("invalid fixture CRLF"); }
                return new String(bytes.toByteArray(), StandardCharsets.ISO_8859_1);
            }
            if (bytes.size() >= 8192) { throw new IOException("fixture line limit"); }
            bytes.write(value);
        }
    }

    /** One bounded local worker; records assertions rather than swallowing them. */
    static final class Server implements AutoCloseable {
        final ServerSocket listener;
        final AtomicInteger connections = new AtomicInteger();
        final AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
        private final List<Socket> sockets = new ArrayList<Socket>();
        private final Thread worker;

        Server(final Handler handler) throws IOException {
            listener = new ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"));
            worker = new Thread(() -> {
                while (!listener.isClosed()) {
                    try (Socket socket = listener.accept()) {
                        socket.setSoTimeout(3000);
                        synchronized (sockets) { sockets.add(socket); }
                        try { handler.handle(socket, connections.incrementAndGet()); }
                        finally { synchronized (sockets) { sockets.remove(socket); } }
                    } catch (IOException expectedDisconnect) {
                        // Negative protocol/deadline cases intentionally terminate connections.
                    } catch (Throwable unexpected) { failure.compareAndSet(null, unexpected); return; }
                }
            }, "cognivium-transport-fixture");
            worker.setDaemon(true);
            worker.start();
        }
        String origin() { return "http://127.0.0.1:" + listener.getLocalPort(); }
        @Override public void close() throws IOException {
            listener.close();
            synchronized (sockets) { for (Socket socket : sockets) { socket.close(); } }
            try { worker.join(3000L); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); throw new IOException(interrupted); }
            if (worker.isAlive()) { throw new AssertionError("fixture did not terminate"); }
            if (failure.get() != null) { throw new AssertionError("server assertion", failure.get()); }
        }
    }
}
