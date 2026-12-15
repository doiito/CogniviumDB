package io.cogniviumdb;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermission;
import java.util.EnumSet;
import static io.cogniviumdb.TransportTestSupport.*;

public final class ClientTlsConfigContractTest {
    private ClientTlsConfigContractTest() {}

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 1) { throw new AssertionError("PEM CA path required"); }
        String ca = arguments[0];
        ClientConfig configured = ClientConfig.builder("https://localhost:8443", "contract-token")
                .serverCAFile(ca).serverName("localhost").build();
        if (!configured.tls().configured() || configured.toString().contains(ca)
                || configured.toString().contains("contract-token")) {
            throw new AssertionError("TLS configuration was not loaded and redacted");
        }
        rejects(ClientException.Kind.CONFIGURATION,
                () -> new CogniviumClient(configured, new Stub()));

        rejects(ClientException.Kind.CONFIGURATION,
                () -> ClientConfig.builder("https://localhost", "contract-token")
                        .serverCAFile(ca).build());
        rejects(ClientException.Kind.CONFIGURATION,
                () -> ClientConfig.builder("https://localhost", "contract-token")
                        .serverCAFile(ca).serverName("LOCALHOST").build());
        rejects(ClientException.Kind.CONFIGURATION,
                () -> ClientConfig.builder("https://localhost", "contract-token")
                        .clientCertificateFile(ca).serverName("localhost").build());
        rejects(ClientException.Kind.CONFIGURATION,
                () -> ClientConfig.builder("http://localhost", "contract-token")
                        .allowInsecureLoopback(true).serverCAFile(ca).serverName("localhost").build());
        privateFileFailures(ca);
        System.out.println("PASS client-tls-config-private-bounded-and-redacted");
    }

    private static void privateFileFailures(String source) throws Exception {
        Path directory = Files.createTempDirectory("cognivium-java-tls-");
        Path copied = directory.resolve("ca.pem");
        Path linked = directory.resolve("ca-link.pem");
        try {
            Files.copy(Paths.get(source), copied);
            try {
                Files.setPosixFilePermissions(copied, EnumSet.of(
                        PosixFilePermission.OWNER_READ, PosixFilePermission.GROUP_READ));
                assertRejectedWithoutPath(copied);
                Files.setPosixFilePermissions(copied, EnumSet.of(PosixFilePermission.OWNER_READ));
                Files.createSymbolicLink(linked, copied);
                assertRejectedWithoutPath(linked);
            } catch (UnsupportedOperationException ignored) {
                // Non-POSIX platforms retain the absolute/no-follow/regular-file checks.
            }
        } finally {
            Files.deleteIfExists(linked);
            Files.deleteIfExists(copied);
            Files.deleteIfExists(directory);
        }
    }

    private static void assertRejectedWithoutPath(Path path) throws Exception {
        try {
            ClientConfig.builder("https://localhost", "contract-token")
                    .serverCAFile(path.toString()).serverName("localhost").build();
            throw new AssertionError("unsafe TLS path was accepted");
        } catch (ClientException error) {
            equal(ClientException.Kind.CONFIGURATION, error.getKind());
            if (error.getMessage().contains(path.toString())) {
                throw new AssertionError("TLS error exposed its private path");
            }
        }
    }

    private static final class Stub implements HttpTransport {
        @Override public TransportResponse exchange(TransportRequest request) throws IOException {
            throw new AssertionError("custom transport must not be accepted");
        }
        @Override public void close() {}
    }
}
