package io.cogniviumdb;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.util.concurrent.atomic.AtomicInteger;

/** Actual body consumption then disconnect; no alternate transport or fake exception. */
public final class TransportReplayContractTest {
    private TransportReplayContractTest() {}
    public static void main(String[] arguments) throws Exception {
        AtomicInteger writes = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            while (exchange.getRequestBody().read() != -1) { /* consume the actual body */ }
            writes.incrementAndGet();
            exchange.close();
        });
        server.start();
        try (CogniviumClient client = new CogniviumClient(ClientConfig.builder(
                "http://127.0.0.1:" + server.getAddress().getPort(), "contract-token")
                .allowInsecureLoopback(true).build())) {
            try { client.ingest("same-key", "{\"n\":1}"); throw new AssertionError("expected uncertain transport failure"); }
            catch (ClientException error) {
                if (error.getKind() != ClientException.Kind.TRANSPORT || writes.get() != 1) {
                    throw new AssertionError("uncertain body was replayed: writes=" + writes.get(), error);
                }
            }
        } finally { server.stop(0); }
        System.out.println("PASS committed-body-disconnect-is-not-replayed");
    }
}
