package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

public final class SignedGovernanceE2eTest {
    private static final String SCENARIO_ENVIRONMENT = "COGNIVIUM_SIGNED_SDK_SCENARIO";
    private static final Set<String> SCENARIO_FIELDS = new HashSet<String>(Arrays.asList(
            "format", "base_url", "deletion_id", "initial_revision", "initial_revision_commit_seq",
            "source", "reason", "initiator_bearer_token", "approval_bearer_token",
            "reader_bearer_token"));

    private SignedGovernanceE2eTest() {}

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 0) {
            throw new AssertionError("signed governance runner accepts no command-line values");
        }
        Map<String, Object> scenario = loadScenario();
        String baseUrl = text(scenario, "base_url");
        String deletionId = text(scenario, "deletion_id");
        String initiator = text(scenario, "initiator_bearer_token");
        String approval = text(scenario, "approval_bearer_token");
        BigInteger initialRevision = number(scenario, "initial_revision");
        BigInteger initialCommit = number(scenario, "initial_revision_commit_seq");
        String establishBody = "{\"source\":\"" + text(scenario, "source")
                + "\",\"reason\":\"" + text(scenario, "reason")
                + "\",\"expected_revision\":" + initialRevision
                + ",\"expected_revision_commit_seq\":" + initialCommit + "}";

        try (CogniviumClient client = new CogniviumClient(ClientConfig.builder(baseUrl, initiator)
                .requestTimeoutMillis(10000).allowInsecureLoopback(true).build())) {
            Map<String, Object> first = object(client.establishDeletionHold(deletionId, approval, establishBody));
            BigInteger establishCommit = receipt(first, initialRevision.add(BigInteger.ONE), false);
            if (establishCommit.compareTo(initialCommit) <= 0) {
                throw new AssertionError("establish commit did not advance");
            }
            Map<String, Object> replay = object(client.establishDeletionHold(deletionId, approval, establishBody));
            sameReceipt(first, replay);
            equal(establishCommit, receipt(replay, initialRevision.add(BigInteger.ONE), true),
                    "establish replay commit");

            String releaseBody = "{\"expected_revision\":" + initialRevision.add(BigInteger.ONE)
                    + ",\"expected_revision_commit_seq\":" + establishCommit + "}";
            Map<String, Object> released = object(client.releaseDeletionHold(deletionId, approval, releaseBody));
            BigInteger releaseCommit = receipt(released, initialRevision.add(BigInteger.valueOf(2)), false);
            equal(establishCommit.add(BigInteger.ONE), releaseCommit, "release commit");
            Map<String, Object> releaseReplay = object(client.releaseDeletionHold(deletionId, approval, releaseBody));
            sameReceipt(released, releaseReplay);
            equal(releaseCommit, receipt(releaseReplay, initialRevision.add(BigInteger.valueOf(2)), true),
                    "release replay commit");

            try (CogniviumClient reader = new CogniviumClient(ClientConfig.builder(
                    baseUrl, text(scenario, "reader_bearer_token"))
                    .requestTimeoutMillis(10000).allowInsecureLoopback(true).build())) {
                Map<String, Object> record = object(reader.getDeletionRecord(deletionId));
                equal(initialRevision.add(BigInteger.valueOf(2)), record.get("revision"), "final revision");
                equal(releaseCommit, record.get("revision_commit_seq"), "final revision commit");
                equal(null, record.get("hold"), "final hold");
            }
        }
    }

    private static Map<String, Object> loadScenario() throws Exception {
        String value = System.getenv(SCENARIO_ENVIRONMENT);
        if (value == null || value.isEmpty()) {
            throw new AssertionError("signed governance scenario is required");
        }
        Path path = Paths.get(value);
        long size = Files.size(path);
        if (!Files.isRegularFile(path) || size <= 0 || size > 64 * 1024) {
            throw new AssertionError("signed governance scenario metadata is invalid");
        }
        Set<PosixFilePermission> expected = new HashSet<PosixFilePermission>(Arrays.asList(
                PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
        if (!Files.getPosixFilePermissions(path).equals(expected)) {
            throw new AssertionError("signed governance scenario permissions are invalid");
        }
        byte[] bytes = Files.readAllBytes(path);
        Map<String, Object> scenario = JsonObjectParser.parseExact(bytes);
        Arrays.fill(bytes, (byte) 0);
        if (!scenario.keySet().equals(SCENARIO_FIELDS)
                || !"cognivium.signed-sdk-governance-e2e.v1".equals(scenario.get("format"))) {
            throw new AssertionError("signed governance scenario schema is invalid");
        }
        text(scenario, "base_url");
        text(scenario, "deletion_id");
        text(scenario, "source");
        text(scenario, "reason");
        text(scenario, "initiator_bearer_token");
        text(scenario, "approval_bearer_token");
        text(scenario, "reader_bearer_token");
        if (number(scenario, "initial_revision").signum() <= 0
                || number(scenario, "initial_revision_commit_seq").signum() <= 0) {
            throw new AssertionError("signed governance scenario revisions are invalid");
        }
        return scenario;
    }

    private static String text(Map<String, Object> value, String key) {
        Object item = value.get(key);
        if (!(item instanceof String) || ((String) item).isEmpty()) {
            throw new AssertionError("signed governance scenario text is invalid");
        }
        return (String) item;
    }

    private static BigInteger number(Map<String, Object> value, String key) {
        Object item = value.get(key);
        if (!(item instanceof BigInteger)) {
            throw new AssertionError("signed governance scenario number is invalid");
        }
        return (BigInteger) item;
    }

    private static Map<String, Object> object(Response response) throws ClientException {
        return JsonObjectParser.parseExact(response.getBody());
    }

    private static BigInteger receipt(Map<String, Object> value, BigInteger version, boolean replay) {
        if (!(value.get("id") instanceof String) || ((String) value.get("id")).isEmpty()
                || !(value.get("trace_id") instanceof String) || ((String) value.get("trace_id")).isEmpty()) {
            throw new AssertionError("signed governance receipt identity is invalid");
        }
        equal(version, value.get("version"), "receipt version");
        equal(Boolean.valueOf(replay), value.get("idempotent_replay"), "receipt replay marker");
        Object commit = value.get("commit_seq");
        if (!(commit instanceof BigInteger) || ((BigInteger) commit).signum() <= 0) {
            throw new AssertionError("receipt commit is invalid");
        }
        return (BigInteger) commit;
    }

    private static void sameReceipt(Map<String, Object> first, Map<String, Object> second) {
        for (String field : Arrays.asList("id", "version", "commit_seq", "trace_id")) {
            equal(first.get(field), second.get(field), "replay " + field);
        }
    }

    private static void equal(Object expected, Object actual, String name) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(name + " mismatch");
        }
    }
}
