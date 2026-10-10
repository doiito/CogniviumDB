package io.cogniviumdb;

import java.io.InputStream;
import java.net.InetAddress;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLException;
import static io.cogniviumdb.TransportTestSupport.*;

/** Isolated JVMs set test-only truststore before JSSE initialization. No trust-all callback. */
public final class TlsTransportContractTest {
    private TlsTransportContractTest() {}
    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 2) { throw new AssertionError("server keystore and expected mode required"); }
        boolean success = "trusted".equals(arguments[1]);
        KeyStore keys = KeyStore.getInstance("PKCS12");
        char[] password = "local-test-only".toCharArray();
        try (InputStream input = Files.newInputStream(Paths.get(arguments[0]))) { keys.load(input,password); }
        KeyManagerFactory managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        managers.init(keys,password);
        SSLContext context = SSLContext.getInstance("TLS"); context.init(managers.getKeyManagers(),null,null);
        AtomicReference<Throwable> failure = new AtomicReference<Throwable>(); AtomicInteger requests = new AtomicInteger();
        try (SSLServerSocket listener = (SSLServerSocket)context.getServerSocketFactory().createServerSocket(0,16,InetAddress.getByName("127.0.0.1"))) {
            listener.setSoTimeout(3000);
            Thread server = new Thread(() -> {
                try (SSLSocket socket = (SSLSocket)listener.accept()) {
                    socket.setSoTimeout(2000); socket.startHandshake();
                    String protocol = socket.getSession().getProtocol();
                    if (!"TLSv1.2".equals(protocol) && !"TLSv1.3".equals(protocol)) { throw new AssertionError("weak TLS " + protocol); }
                    byte[] body = consumeRequest(socket);
                    if (body != null) {
                        requests.incrementAndGet(); equal("{}",new String(body,java.nio.charset.StandardCharsets.UTF_8));
                        socket.getOutputStream().write(bytes(response("Content-Length: 2\r\nConnection: close\r\n","{}")));
                    }
                } catch (SSLException expected) { if (success) { failure.set(expected); } }
                catch (Throwable unexpected) { failure.set(unexpected); }
            },"cognivium-tls-fixture");
            server.setDaemon(true); server.start();
            try (CogniviumClient client = new CogniviumClient(ClientConfig.builder("https://127.0.0.1:" + listener.getLocalPort(),"contract-token")
                    .connectTimeoutMillis(1000).requestTimeoutMillis(2000).build())) {
                if (success) { equal("{}",client.query("{}").getBodyUtf8()); }
                else { rejects(ClientException.Kind.TRANSPORT, () -> client.query("{}")); }
            }
            server.join(3000L);
            if (server.isAlive() || failure.get() != null) { throw new AssertionError("TLS fixture failed",failure.get()); }
            equal(success ? 1 : 0,requests.get());
        }
        System.out.println("PASS tls-" + arguments[1] + "-system-jsse-verification");
    }
}
