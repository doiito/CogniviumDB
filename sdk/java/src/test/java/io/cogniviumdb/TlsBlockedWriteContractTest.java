package io.cogniviumdb;

import java.io.InputStream;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import static io.cogniviumdb.TransportTestSupport.*;

public final class TlsBlockedWriteContractTest {
    private TlsBlockedWriteContractTest() {}
    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 1) { throw new AssertionError("trusted server keystore required"); }
        KeyStore keys = KeyStore.getInstance("PKCS12"); char[] password = "local-test-only".toCharArray();
        try (InputStream input = Files.newInputStream(Paths.get(arguments[0]))) { keys.load(input,password); }
        KeyManagerFactory managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm()); managers.init(keys,password);
        SSLContext context = SSLContext.getInstance("TLS"); context.init(managers.getKeyManagers(),null,null);
        AtomicReference<Throwable> serverFailure = new AtomicReference<Throwable>();
        AtomicReference<Throwable> result = new AtomicReference<Throwable>(); CountDownLatch warm = new CountDownLatch(1);
        try (SSLServerSocket listener = (SSLServerSocket)context.getServerSocketFactory().createServerSocket(0,16,InetAddress.getByName("127.0.0.1"))) {
            listener.setSoTimeout(3000);
            Thread server = new Thread(() -> {
                try (SSLSocket socket = (SSLSocket)listener.accept()) {
                    socket.setSoTimeout(2000); socket.startHandshake(); consumeRequest(socket);
                    socket.setReceiveBufferSize(1024);
                    socket.getOutputStream().write(bytes(response("Content-Length: 2\r\n","{}"))); warm.countDown();
                    // Does not consume the mutation. Finite cleanup even if a broken watchdog deadlocks.
                    Thread.sleep(1200L);
                } catch (Throwable failure) { serverFailure.set(failure); }
            },"cognivium-tls-blocked-server");
            server.setDaemon(true); server.start();
            try (CogniviumClient client = new CogniviumClient(ClientConfig.builder("https://127.0.0.1:" + listener.getLocalPort(),"contract-token")
                    .requestTimeoutMillis(2000).build())) {
                equal("{}",client.query("{}").getBodyUtf8());
                if (!warm.await(1L,TimeUnit.SECONDS)) { throw new AssertionError("TLS connection not warmed"); }
                String body = repeat("x",8 * 1024 * 1024);
                Thread caller = new Thread(() -> {
                    try { client.execute(Endpoint.ingest(),body,RequestOptions.idempotent("key").withTimeoutMillis(200)); }
                    catch (Throwable failure) { result.set(failure); }
                },"cognivium-tls-blocked-caller");
                caller.setDaemon(true); long start = System.nanoTime(); caller.start();
                boolean blocked = false; long observeUntil = start + 150000000L;
                while (caller.isAlive() && System.nanoTime() < observeUntil) {
                    for (StackTraceElement frame : caller.getStackTrace()) {
                        if ((frame.getClassName().contains("NioSocketImpl") && frame.getMethodName().contains("Write"))
                                || (frame.getClassName().contains("SocketOutputStream") && frame.getMethodName().contains("socketWrite"))) {
                            System.out.println("TLS_BLOCKED_WRITE_FRAME " + frame); blocked = true;
                        }
                    }
                    if (blocked) { break; } Thread.sleep(5L);
                }
                caller.join(500L);
                if (!blocked || caller.isAlive() || System.nanoTime() - start > 700000000L
                        || !(result.get() instanceof ClientException)) { throw new AssertionError("TLS write watchdog not proved",result.get()); }
                equal(ClientException.Kind.TIMEOUT,((ClientException)result.get()).getKind());
            }
            server.join(2000L);
            if (server.isAlive() || serverFailure.get() != null) { throw new AssertionError("TLS fixture did not finish",serverFailure.get()); }
        }
        System.out.println("PASS tls-blocked-write-aborts-underlying-tcp-on-original-deadline");
    }
}
