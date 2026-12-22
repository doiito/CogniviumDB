package io.cogniviumdb;

import java.io.InputStream;
import java.net.InetAddress;
import java.net.SocketException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509TrustManager;
import static io.cogniviumdb.TransportTestSupport.*;

/** Isolated JVMs set test-only truststore before JSSE initialization. No trust-all callback. */
public final class TlsTransportContractTest {
    private TlsTransportContractTest() {}

    // A hostname mismatch must exercise a trusted leaf, not a missing truststore.
    private static void checkFixtureTrust(KeyStore keys, boolean trusted) throws Exception {
        X509Certificate leaf = (X509Certificate) keys.getCertificate("server");
        leaf.checkValidity();
        TrustManagerFactory factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        factory.init((KeyStore) null);
        for (TrustManager manager : factory.getTrustManagers()) {
            if (manager instanceof X509TrustManager) {
                X509Certificate[] issuers = ((X509TrustManager) manager).getAcceptedIssuers();
                equal(trusted, Arrays.asList(issuers).contains(leaf));
                return;
            }
        }
        throw new AssertionError("missing system X509 trust manager");
    }

    private static void requireCertificateRejection(CogniviumClient client) throws Exception {
        try {
            client.query("{}");
            throw new AssertionError("accepted invalid server certificate");
        } catch (ClientException failure) {
            equal(ClientException.Kind.TRANSPORT, failure.getKind());
            Throwable handshake = failure.getCause();
            if (!(handshake instanceof SSLHandshakeException)
                    || !(handshake.getCause() instanceof CertificateException)) {
                throw new AssertionError("missing client certificate verification failure", failure);
            }
        }
    }

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 2) { throw new AssertionError("server keystore and expected mode required"); }
        boolean success = "trusted".equals(arguments[1]);
        boolean untrusted = "untrusted".equals(arguments[1]);
        if (!success && !untrusted && !"wrong-hostname".equals(arguments[1])) {
            throw new AssertionError("unknown TLS fixture mode");
        }
        KeyStore keys = KeyStore.getInstance("PKCS12");
        char[] password = "local-test-only".toCharArray();
        try (InputStream input = Files.newInputStream(Paths.get(arguments[0]))) { keys.load(input,password); }
        checkFixtureTrust(keys, !untrusted);
        KeyManagerFactory managers = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        managers.init(keys,password);
        SSLContext context = SSLContext.getInstance("TLS"); context.init(managers.getKeyManagers(),null,null);
        AtomicReference<Throwable> failure = new AtomicReference<Throwable>(); AtomicInteger requests = new AtomicInteger();
        try (SSLServerSocket listener = (SSLServerSocket)context.getServerSocketFactory().createServerSocket(0,16,InetAddress.getByName("127.0.0.1"))) {
            listener.setSoTimeout(3000);
            Thread server = new Thread(() -> {
                try (SSLSocket socket = (SSLSocket)listener.accept()) {
                    socket.setSoTimeout(2000);
                    try {
                        socket.startHandshake();
                    } catch (SSLException | SocketException rejected) {
                        // TLS 1.3 peers can close after Certificate while JSSE is
                        // still writing Finished. Require client-side proof below.
                        if (success) { throw rejected; }
                        return;
                    }
                    if (!success) { throw new AssertionError("unexpected successful TLS handshake"); }
                    String protocol = socket.getSession().getProtocol();
                    if (!"TLSv1.3".equals(protocol)) { throw new AssertionError("unexpected TLS " + protocol); }
                    byte[] body = consumeRequest(socket);
                    if (body != null) {
                        requests.incrementAndGet(); equal("{}",new String(body,java.nio.charset.StandardCharsets.UTF_8));
                        socket.getOutputStream().write(bytes(response("Content-Length: 2\r\nConnection: close\r\n","{}")));
                    }
                } catch (Throwable unexpected) { failure.set(unexpected); }
            },"cognivium-tls-fixture");
            server.setDaemon(true); server.start();
            try (CogniviumClient client = new CogniviumClient(ClientConfig.builder("https://127.0.0.1:" + listener.getLocalPort(),"contract-token")
                    .connectTimeoutMillis(1000).requestTimeoutMillis(2000).build())) {
                if (success) { equal("{}",client.query("{}").getBodyUtf8()); }
                else { requireCertificateRejection(client); }
            }
            server.join(3000L);
            if (server.isAlive() || failure.get() != null) { throw new AssertionError("TLS fixture failed",failure.get()); }
            equal(success ? 1 : 0,requests.get());
        }
        System.out.println("PASS tls-" + arguments[1] + "-system-jsse-verification");
    }
}
