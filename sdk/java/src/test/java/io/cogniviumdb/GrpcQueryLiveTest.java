package io.cogniviumdb;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermission;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public final class GrpcQueryLiveTest {
    private static final int MAXIMUM_SCENARIO_BYTES = 16 * 1024;

    private GrpcQueryLiveTest() {}

    public static void main(String[] arguments) {
        if (arguments.length != 1) { fail("ArgumentError"); }
        try {
            Scenario scenario = readScenario(arguments[0]);
            if ("positive".equals(scenario.mode)) {
                positive(scenario);
            } else if ("cancel".equals(scenario.mode)) {
                cancel(scenario);
            } else if ("reject".equals(scenario.mode)) {
                reject(scenario);
            } else {
                throw new ClientException(ClientException.Kind.INVALID_REQUEST,
                        "unsupported live scenario mode");
            }
            System.out.println("JAVA GRPC LIVE PASS: " + scenario.mode);
        } catch (LiveStageException error) {
            fail(error.stage);
        } catch (GrpcServerException error) {
            fail("GrpcServerException:" + error.getStatus().name());
        } catch (ClientException error) {
            fail("ClientException:" + error.getKind().name());
        } catch (Exception error) {
            fail(error.getClass().getSimpleName());
        }
    }

    private static void positive(Scenario scenario) throws Exception {
        GrpcQueryClient client;
        try {
            client = client(scenario, 32);
        } catch (ClientException error) {
            throw stage("PositiveClient", error);
        }
        GrpcPageStream stream;
        try {
            stream = client.streamPages(query(), streamOptions());
        } catch (ClientException | GrpcServerException error) {
            closeQuietly(client);
            throw stage("PositiveOpen", error);
        }
        try {
            requireIds(readIds(stream));
        } catch (ClientException | GrpcServerException error) {
            closeQuietly(client);
            throw stage("PositiveReceive", error);
        }
        try {
            client.close();
        } catch (ClientException error) {
            throw stage("PositiveClose", error);
        }
    }

    private static void cancel(Scenario scenario) throws Exception {
        String phase = "CancelClient";
        try (GrpcQueryClient client = client(scenario, 1)) {
            phase = "CancelOpen";
            GrpcPageStream first = client.streamPages(query(), streamOptions());
            phase = "CancelFirstPage";
            Optional<QueryPage> firstPage = first.receive();
            if (!firstPage.isPresent()
                    || !pageIds(firstPage.get()).equals(
                            Collections.singletonList("resource-a"))) {
                throw protocol("cancellation did not receive the first page");
            }
            phase = "CancelConcurrency";
            try {
                GrpcPageStream extra = client.streamPages(query(), streamOptions());
                extra.close();
                throw protocol("active stream did not retain its concurrency slot");
            } catch (ClientException expected) {
                if (expected.getKind() != ClientException.Kind.INVALID_REQUEST) {
                    throw expected;
                }
            }
            phase = "CancelAfterRead";
            first.close();
            requireIds(readIds(openAfterRelease(client)));

            phase = "CancelOpenUnused";
            GrpcPageStream unused = client.streamPages(query(), streamOptions());
            phase = "CancelBeforeReceive";
            unused.close();
            requireIds(readIds(openAfterRelease(client)));
            phase = "CancelClose";
        } catch (ClientException | GrpcServerException error) {
            throw stage(phase, error);
        }
    }

    private static void reject(Scenario scenario) throws Exception {
        Set<String> expected = new HashSet<String>(scenario.expectedStatuses);
        if (expected.isEmpty()) { throw protocol("expected statuses are empty"); }
        GrpcQueryClient client = null;
        try {
            client = client(scenario, 32);
            GrpcPageStream stream;
            try {
                stream = client.streamPages(query(), streamOptions());
            } catch (GrpcServerException error) {
                if (expected.contains(error.getStatus().name())) {
                    return;
                }
                throw error;
            } catch (ClientException error) {
                if (error.getKind() == ClientException.Kind.TRANSPORT
                        && expected.contains("TRANSPORT_UNAVAILABLE")) {
                    return;
                }
                throw error;
            }
            int pages = 0;
            try {
                while (true) {
                    Optional<QueryPage> page;
                    try {
                        page = stream.receive();
                    } catch (GrpcServerException error) {
                        if (pages == 0 && expected.contains(error.getStatus().name())) {
                            return;
                        }
                        throw error;
                    } catch (ClientException error) {
                        if (pages == 0 && error.getKind() == ClientException.Kind.TRANSPORT
                                && expected.contains("TRANSPORT_UNAVAILABLE")) {
                            return;
                        }
                        throw error;
                    }
                    if (!page.isPresent()) {
                        throw protocol("rejected stream completed without an error");
                    }
                    pages++;
                }
            } finally {
                stream.close();
            }
        } finally {
            if (client != null) { client.close(); }
        }
    }

    private static GrpcQueryClient client(Scenario scenario, int maximumStreams)
            throws ClientException {
        ClientConfig config = ClientConfig.builder(scenario.baseUrl, scenario.bearerToken)
                .requestTimeoutMillis(10000)
                .serverCAFile(scenario.serverCAFile)
                .clientCertificateFile(scenario.clientCertificateFile)
                .clientPrivateKeyFile(scenario.clientPrivateKeyFile)
                .serverName("localhost")
                .build();
        return new GrpcQueryClient(config, GrpcClientOptions.builder()
                .maxConcurrentStreams(maximumStreams).build());
    }

    private static GrpcStreamOptions streamOptions() throws ClientException {
        return GrpcStreamOptions.builder()
                .purpose("research")
                .workspace("space-a")
                .pageRows(1)
                .execution(QueryExecution.AUTO)
                .build();
    }

    private static Map<String, Object> query() {
        LinkedHashMap<String, Object> output = new LinkedHashMap<String, Object>();
        output.put("cypher", "MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 4");
        output.put("deadline_ms", Integer.valueOf(30000));
        return output;
    }

    private static GrpcPageStream openAfterRelease(GrpcQueryClient client) throws Exception {
        long deadline = System.nanoTime() + 1000000000L;
        while (true) {
            try {
                return client.streamPages(query(), streamOptions());
            } catch (ClientException error) {
                if (error.getKind() != ClientException.Kind.INVALID_REQUEST
                        || System.nanoTime() >= deadline) {
                    throw error;
                }
                Thread.sleep(5L);
            }
        }
    }

    private static List<String> readIds(GrpcPageStream stream) throws Exception {
        ArrayList<String> output = new ArrayList<String>();
        try {
            while (true) {
                Optional<QueryPage> page = stream.receive();
                if (!page.isPresent()) { return output; }
                output.addAll(pageIds(page.get()));
            }
        } finally {
            stream.close();
        }
    }

    private static List<String> pageIds(QueryPage page) throws ClientException {
        ArrayList<String> output = new ArrayList<String>();
        for (Object value : page.getRows()) {
            if (!(value instanceof Map)) { throw protocol("query row is not an object"); }
            Object id = ((Map<?, ?>) value).get("id");
            if (!(id instanceof String)) { throw protocol("query row ID is invalid"); }
            output.add((String) id);
        }
        return output;
    }

    private static void requireIds(List<String> values) throws ClientException {
        Collections.sort(values);
        if (!values.equals(Arrays.asList("resource-a", "resource-b", "resource-c"))) {
            throw protocol("consumer returned unexpected rows");
        }
    }

    private static Scenario readScenario(String value) throws ClientException {
        Path path;
        try {
            path = Paths.get(value);
        } catch (RuntimeException error) {
            throw invalidScenario();
        }
        if (!path.isAbsolute()) { throw invalidScenario(); }
        BasicFileAttributes before = attributes(path);
        if (!before.isRegularFile() || before.isSymbolicLink() || before.size() < 1
                || before.size() > MAXIMUM_SCENARIO_BYTES) {
            throw invalidScenario();
        }
        validatePermissions(path);
        byte[] body = new byte[(int) before.size()];
        OpenOption[] options = {StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS};
        try (FileChannel channel = FileChannel.open(path, options)) {
            ByteBuffer target = ByteBuffer.wrap(body);
            while (target.hasRemaining()) {
                if (channel.read(target) < 0) { throw invalidScenario(); }
            }
            if (channel.read(ByteBuffer.allocate(1)) >= 0 || channel.size() != before.size()) {
                throw invalidScenario();
            }
        } catch (IOException error) {
            throw invalidScenario();
        }
        if (!sameIdentity(before, attributes(path))) { throw invalidScenario(); }
        Map<String, Object> object = JsonObjectParser.parseGeneralExact(
                body, MAXIMUM_SCENARIO_BYTES, 256, 8);
        Set<String> expectedKeys = new HashSet<String>(Arrays.asList(
                "base_url", "bearer_token", "client_certificate_file",
                "client_private_key_file", "expected_statuses", "mode",
                "server_ca_file"));
        if (!object.keySet().equals(expectedKeys)) { throw invalidScenario(); }
        return new Scenario(requiredString(object, "base_url"),
                requiredString(object, "bearer_token"),
                requiredString(object, "client_certificate_file"),
                requiredString(object, "client_private_key_file"),
                requiredStrings(object, "expected_statuses"),
                requiredString(object, "mode"),
                requiredString(object, "server_ca_file"));
    }

    private static String requiredString(Map<String, Object> object, String name)
            throws ClientException {
        Object value = object.get(name);
        if (!(value instanceof String) || ((String) value).isEmpty()) {
            throw invalidScenario();
        }
        return (String) value;
    }

    private static List<String> requiredStrings(Map<String, Object> object, String name)
            throws ClientException {
        Object value = object.get(name);
        if (!(value instanceof List) || ((List<?>) value).size() > 16) {
            throw invalidScenario();
        }
        ArrayList<String> output = new ArrayList<String>();
        for (Object item : (List<?>) value) {
            if (!(item instanceof String) || ((String) item).isEmpty()) {
                throw invalidScenario();
            }
            output.add((String) item);
        }
        return Collections.unmodifiableList(output);
    }

    private static BasicFileAttributes attributes(Path path) throws ClientException {
        try {
            return Files.readAttributes(path, BasicFileAttributes.class,
                    LinkOption.NOFOLLOW_LINKS);
        } catch (IOException error) {
            throw invalidScenario();
        }
    }

    private static void validatePermissions(Path path) throws ClientException {
        try {
            Set<PosixFilePermission> actual = Files.getPosixFilePermissions(
                    path, LinkOption.NOFOLLOW_LINKS);
            Set<PosixFilePermission> readOnly = EnumSet.of(PosixFilePermission.OWNER_READ);
            Set<PosixFilePermission> readWrite = EnumSet.of(
                    PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);
            if (!(actual.equals(readOnly) || actual.equals(readWrite))) {
                throw invalidScenario();
            }
        } catch (UnsupportedOperationException ignored) {
            // No POSIX mode bits; no-follow identity checks remain mandatory.
        } catch (IOException error) {
            throw invalidScenario();
        }
    }

    private static boolean sameIdentity(BasicFileAttributes left,
                                        BasicFileAttributes right) {
        Object leftKey = left.fileKey();
        Object rightKey = right.fileKey();
        return left.size() == right.size()
                && left.lastModifiedTime().equals(right.lastModifiedTime())
                && (leftKey == null ? rightKey == null : leftKey.equals(rightKey));
    }

    private static ClientException invalidScenario() {
        return new ClientException(ClientException.Kind.INVALID_REQUEST,
                "live scenario is invalid");
    }

    private static ClientException protocol(String message) {
        return new ClientException(ClientException.Kind.PROTOCOL, message);
    }

    private static LiveStageException stage(String stage, Exception error) {
        String suffix;
        if (error instanceof ClientException) {
            suffix = ((ClientException) error).getKind().name();
        } else if (error instanceof GrpcServerException) {
            suffix = ((GrpcServerException) error).getStatus().name();
        } else {
            suffix = error.getClass().getSimpleName();
        }
        StringBuilder classification = new StringBuilder(stage).append(':').append(suffix);
        Throwable cause = error.getCause();
        for (int depth = 0; cause != null && depth < 4; depth++, cause = cause.getCause()) {
            classification.append(':').append(cause.getClass().getSimpleName());
        }
        return new LiveStageException(classification.toString());
    }

    private static void closeQuietly(GrpcQueryClient client) {
        try {
            client.close();
        } catch (ClientException ignored) {
            // Preserve the primary low-cardinality stage classification.
        }
    }

    private static void fail(String name) {
        System.err.println("JAVA GRPC LIVE FAIL: " + name);
        System.exit(1);
    }

    private static final class Scenario {
        private final String baseUrl;
        private final String bearerToken;
        private final String clientCertificateFile;
        private final String clientPrivateKeyFile;
        private final List<String> expectedStatuses;
        private final String mode;
        private final String serverCAFile;

        Scenario(String baseUrl, String bearerToken, String clientCertificateFile,
                 String clientPrivateKeyFile, List<String> expectedStatuses,
                 String mode, String serverCAFile) {
            this.baseUrl = baseUrl;
            this.bearerToken = bearerToken;
            this.clientCertificateFile = clientCertificateFile;
            this.clientPrivateKeyFile = clientPrivateKeyFile;
            this.expectedStatuses = expectedStatuses;
            this.mode = mode;
            this.serverCAFile = serverCAFile;
        }
    }

    private static final class LiveStageException extends Exception {
        private static final long serialVersionUID = 1L;
        private final String stage;

        LiveStageException(String stage) { this.stage = stage; }
    }
}
