package io.cogniviumdb;

import java.io.IOException;
import java.net.Socket;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import static io.cogniviumdb.TransportTestSupport.*;

public final class SocketTransportContractTest {
    private SocketTransportContractTest() {}
    public static void main(String[] arguments) throws Exception {
        check("socket-connection-reused-ten-exchanges", SocketTransportContractTest::reuse);
        check("socket-error-response-is-not-reused-or-replayed", SocketTransportContractTest::errorCloses);
        check("socket-reused-body-disconnect-is-not-replayed", SocketTransportContractTest::reusedDisconnect);
        check("socket-stale-idle-is-not-reconnected-and-replayed", SocketTransportContractTest::stale);
        check("socket-declared-cap-rejected-without-body", () -> {
            try (Server server = new Server((socket, connection) -> {
                consumeRequest(socket); socket.getOutputStream().write(bytes(response("Content-Length: 65\r\n", "")));
                equal(-1, socket.getInputStream().read());
            }); CogniviumClient client = new CogniviumClient(ClientConfig.builder(server.origin(),"contract-token")
                    .allowInsecureLoopback(true).maxResponseBytes(64).build())) {
                rejects(ClientException.Kind.RESPONSE_TOO_LARGE, () -> client.query("{}"));
            }
        });
        check("socket-header-drip-is-absolute-deadline", () -> drip(true));
        check("socket-body-drip-is-absolute-deadline", () -> drip(false));
        check("socket-blocked-write-is-deadline-cancelled", SocketTransportContractTest::blockedWrite);
        check("socket-client-close-cancels-inflight", SocketTransportContractTest::closeActive);
        check("socket-tls-handshake-is-deadline-cancelled", () -> {
            try (Server server = new Server((socket, connection) -> Thread.sleep(200L));
                    CogniviumClient client = new CogniviumClient(ClientConfig.builder(server.origin().replace("http:","https:"),"contract-token")
                            .requestTimeoutMillis(1000).build())) {
                rejects(ClientException.Kind.TIMEOUT, () -> client.execute(Endpoint.query(), "{}", RequestOptions.defaults().withTimeoutMillis(50)));
            }
        });
        for (int status : new int[] {401,407}) {
            check("socket-original-http-error-" + status, () -> {
                AtomicInteger calls = new AtomicInteger();
                try (Server server = new Server((socket, connection) -> {
                    consumeRequest(socket); calls.incrementAndGet();
                    byte[] body = bytes(error());
                    socket.getOutputStream().write(bytes("HTTP/1.1 " + status + " Unauthorized\r\nContent-Type: application/json\r\n"
                            + "X-Cognivium-Protocol-Version: 1\r\nWWW-Authenticate: Basic realm=\"no-negotiation\"\r\n"
                            + "Content-Length: " + body.length + "\r\nConnection: close\r\n\r\n"));
                    socket.getOutputStream().write(body);
                }); CogniviumClient client = new CogniviumClient(config(server.origin()))) {
                    try { client.ingest("key","{}"); throw new AssertionError("missing error"); }
                    catch (ApiException failure) { equal(status,failure.getStatus()); equal(error(),new String(failure.getRawBody(),java.nio.charset.StandardCharsets.UTF_8)); }
                }
                equal(1,calls.get());
            });
        }
    }
    private static void reuse() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Server server = new Server((socket, connection) -> {
            while (consumeRequest(socket) != null) {
                calls.incrementAndGet(); socket.getOutputStream().write(bytes(response("Content-Length: 2\r\n","{}")));
            }
        }); CogniviumClient client = new CogniviumClient(config(server.origin()))) {
            for (int iteration = 0; iteration < 10; iteration++) { equal("{}",client.query("{}").getBodyUtf8()); }
            equal(10,calls.get()); equal(1,server.connections.get());
        }
    }
    private static void errorCloses() throws Exception {
        AtomicInteger successfulWrites = new AtomicInteger();
        try (Server server = new Server((socket, connection) -> {
            byte[] request = consumeRequest(socket);
            if (connection == 1) {
                byte[] body = bytes(error());
                socket.getOutputStream().write(bytes("HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\n"
                        + "X-Cognivium-Protocol-Version: 1\r\nContent-Length: " + body.length + "\r\n\r\n"));
                socket.getOutputStream().write(body);
            } else {
                equal("{\"mutation\":2}",new String(request,java.nio.charset.StandardCharsets.UTF_8));
                successfulWrites.incrementAndGet();
                socket.getOutputStream().write(bytes(response("Content-Length: 2\r\n","{}")));
            }
        }); CogniviumClient client = new CogniviumClient(config(server.origin()))) {
            try { client.query("{}"); throw new AssertionError("missing authorization error"); }
            catch (ApiException failure) {
                equal(403,failure.getStatus());
                equal(error(),new String(failure.getRawBody(),java.nio.charset.StandardCharsets.UTF_8));
            }
            equal("{}",client.ingest("original-key","{\"mutation\":2}").getBodyUtf8());
            equal(2,server.connections.get()); equal(1,successfulWrites.get());
        }
    }
    private static void reusedDisconnect() throws Exception {
        AtomicInteger writes = new AtomicInteger();
        try (Server server = new Server((socket, connection) -> {
            if (connection == 1) {
                consumeRequest(socket); socket.getOutputStream().write(bytes(response("Content-Length: 2\r\n","{}")));
            }
            equal("{\"mutation\":1}",new String(consumeRequest(socket),java.nio.charset.StandardCharsets.UTF_8));
            writes.incrementAndGet();
            if (connection > 1) { socket.getOutputStream().write(bytes(response("Content-Length: 2\r\n","{}"))); }
        }); CogniviumClient client = new CogniviumClient(config(server.origin()))) {
            client.getResource("seed",null);
            rejects(ClientException.Kind.TRANSPORT, () -> client.ingest("original-key","{\"mutation\":1}"));
            equal(1,writes.get()); equal(1,server.connections.get());
        }
    }
    private static void stale() throws Exception {
        CountDownLatch closed = new CountDownLatch(1);
        try (Server server = new Server((socket, connection) -> {
            consumeRequest(socket); socket.getOutputStream().write(bytes(response("Content-Length: 2\r\n","{}")));
            socket.close(); closed.countDown();
        }); CogniviumClient client = new CogniviumClient(config(server.origin()))) {
            client.query("{}");
            if (!closed.await(1L,TimeUnit.SECONDS)) { throw new AssertionError("server close not observed"); }
            rejects(ClientException.Kind.TRANSPORT, () -> client.ingest("original-key","{}")); equal(1,server.connections.get());
        }
    }
    private static void drip(boolean header) throws Exception {
        AtomicInteger calls = new AtomicInteger();
        try (Server server = new Server((socket, connection) -> {
            consumeRequest(socket); calls.incrementAndGet();
            byte[] payload = bytes(response("Content-Length: 2\r\n","{}"));
            if (!header) {
                socket.getOutputStream().write(payload,0,payload.length - 1);
                Thread.sleep(200L); socket.getOutputStream().write('}');
            } else {
                for (byte value : payload) { socket.getOutputStream().write(value); Thread.sleep(30L); }
            }
        }); CogniviumClient client = new CogniviumClient(config(server.origin()))) {
            long start = System.nanoTime();
            rejects(ClientException.Kind.TIMEOUT, () -> client.execute(Endpoint.query(),"{}",RequestOptions.defaults().withTimeoutMillis(80)));
            if (System.nanoTime() - start > 500000000L) { throw new AssertionError("drip escaped deadline watchdog"); }
            equal(1,calls.get());
        }
    }
    private static void blockedWrite() throws Exception {
        CountDownLatch accepted = new CountDownLatch(1);
        AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
        try (Server server = new Server((socket, connection) -> {
            socket.setReceiveBufferSize(1024); accepted.countDown(); Thread.sleep(350L);
        }); CogniviumClient client = new CogniviumClient(config(server.origin()))) {
            String large = repeat("x",8 * 1024 * 1024);
            Thread caller = new Thread(() -> {
                try { client.execute(Endpoint.ingest(),large,RequestOptions.idempotent("key").withTimeoutMillis(200)); }
                catch (Throwable result) { failure.set(result); }
            },"cognivium-blocked-write-caller");
            caller.setDaemon(true); caller.start();
            if (!accepted.await(1L,TimeUnit.SECONDS)) { throw new AssertionError("no accepted socket"); }
            boolean blocked = false;
            long observeUntil = System.nanoTime() + 150000000L;
            while (caller.isAlive() && System.nanoTime() < observeUntil) {
                for (StackTraceElement frame : caller.getStackTrace()) {
                    if ((frame.getClassName().contains("NioSocketImpl") && frame.getMethodName().contains("Write"))
                            || (frame.getClassName().contains("SocketOutputStream") && frame.getMethodName().contains("socketWrite"))) {
                        System.out.println("BLOCKED_WRITE_FRAME " + frame); blocked = true;
                    }
                }
                if (blocked) { break; } Thread.sleep(5L);
            }
            caller.join(1000L);
            if (caller.isAlive() || !blocked || !(failure.get() instanceof ClientException)) { throw new AssertionError("write deadline not proved",failure.get()); }
            equal(ClientException.Kind.TIMEOUT,((ClientException)failure.get()).getKind()); equal(1,server.connections.get());
        }
    }
    @SuppressWarnings("try") // Explicit close is the behavior under test; finally remains a safety net.
    private static void closeActive() throws Exception {
        CountDownLatch received = new CountDownLatch(1); AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
        try (Server server = new Server((socket, connection) -> { consumeRequest(socket); received.countDown(); Thread.sleep(300L); });
                CogniviumClient client = new CogniviumClient(config(server.origin()))) {
            Thread caller = new Thread(() -> { try { client.query("{}"); } catch (Throwable result) { failure.set(result); } },"cognivium-close-caller");
            caller.setDaemon(true); caller.start();
            if (!received.await(1L,TimeUnit.SECONDS)) { throw new AssertionError("no request received"); }
            client.close(); caller.join(500L);
            if (caller.isAlive() || !(failure.get() instanceof ClientException)) { throw new AssertionError("inflight not cancelled",failure.get()); }
            equal(ClientException.Kind.TRANSPORT,((ClientException)failure.get()).getKind()); equal(1,server.connections.get());
        }
    }
}
