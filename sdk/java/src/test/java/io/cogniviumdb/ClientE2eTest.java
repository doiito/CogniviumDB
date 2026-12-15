package io.cogniviumdb;

import java.util.Map;

public final class ClientE2eTest {
    private ClientE2eTest() {}

    public static void main(String[] arguments) throws Exception {
        if (!(arguments.length == 2 || arguments.length == 6)) {
            throw new AssertionError("base URL, bearer token and optional TLS files/name are required");
        }
        try (CogniviumClient client = new CogniviumClient(builder(arguments, arguments[1]).build())) {
            QueryAuditReadPage audit = client.queryAuditHistory(QueryAuditReadRequest.defaults(), "tenant-client-e2e");
            equal(Integer.valueOf(0), Integer.valueOf(audit.entries().size()), "initial Query audit entries");
            equal(null, audit.nextAfterSeq(), "initial Query audit cursor");
            String resource = "{\"id\":\"sdk-java-resource\",\"payload\":{\"kind\":\"resource\","
                    + "\"iri\":\"urn:sdk:java\",\"scope\":\"client-e2e\"},"
                    + "\"attributes\":{\"language\":\"java\"}}";
            Map<String, Object> first = object(client.upsertResource("sdk-java-resource-1", resource));
            Map<String, Object> replay = object(client.upsertResource("sdk-java-resource-1", resource));
            equal(first.get("id"), replay.get("id"), "idempotent resource ID");
            equal(first.get("commit_seq"), replay.get("commit_seq"), "idempotent commit sequence");
            equal(Boolean.FALSE, first.get("idempotent_replay"), "initial replay marker");
            equal(Boolean.TRUE, replay.get("idempotent_replay"), "replay marker");
            Map<String, Object> stored = object(client.getResource("sdk-java-resource", null));
            equal("sdk-java-resource", stored.get("id"), "resource read-back");

            String memory = "{\"id\":\"sdk-java-memory\",\"kind\":\"episodic\","
                    + "\"agent_id\":\"sdk-java-agent\",\"content\":{\"result\":\"ok\"},"
                    + "\"source_digest\":\"sha256:12345678\"}";
            Map<String, Object> memoryWrite = object(client.upsertMemory("sdk-java-memory-1", memory));
            String feedbackRequest = "{\"target\":{\"target_type\":\"memory\","
                    + "\"memory_id\":\"sdk-java-memory\",\"version\":1},"
                    + "\"actor_kind\":\"user\",\"signal\":\"helpful\","
                    + "\"reason\":\"Java SDK live feedback\"}";
            Map<String, Object> feedback = object(
                    client.recordMemoryFeedback("sdk-java-feedback-1", feedbackRequest));
            String reviewerToken = System.getenv("COGNIVIUM_CLIENT_E2E_REVIEWER_TOKEN");
            if (reviewerToken != null) {
                String feedbackId = (String) feedback.get("id");
                String adjudicationRequest = "{\"disposition\":\"invalidated\","
                        + "\"expected_revision\":0,\"expected_revision_commit_seq\":"
                        + feedback.get("commit_seq") + ","
                        + "\"reason\":\"Java SDK independent review\",\"deadline_ms\":5000}";
                try (CogniviumClient reviewer = new CogniviumClient(
                        builder(arguments, reviewerToken).build())) {
                    Map<String, Object> adjudication = object(reviewer.adjudicateMemoryFeedback(
                            feedbackId, "sdk-java-feedback-adjudication-1", adjudicationRequest));
                    Map<String, Object> current = object(client.getMemoryFeedbackAdjudication(feedbackId));
                    equal(adjudication.get("id"), current.get("adjudication_id"),
                            "memory feedback adjudication current");
                    String history = client.searchMemoryFeedbackAdjudications(
                            feedbackId, "{\"limit\":1,\"deadline_ms\":5000}").getBodyUtf8();
                    contains(history, "\"id\":\"" + adjudication.get("id") + "\"",
                            "memory feedback adjudication history");
                }
            }
            String memories = client.listMemories("sdk-java-agent").getBodyUtf8();
            contains(memories, "\"id\":\"sdk-java-memory\"", "memory read-back");
            String searched = client.searchMemories("{\"agent_id\":\"sdk-java-agent\"}").getBodyUtf8();
            contains(searched, "\"id\":\"sdk-java-memory\"", "memory search");
            String outbox = client.outbox("sdk-java-consumer", null, Integer.valueOf(100)).getBodyUtf8();
            contains(outbox, "sdk-java-resource", "resource outbox event");
            contains(outbox, "sdk-java-memory", "memory outbox event");
            String ack = "{\"consumer\":\"sdk-java-consumer\",\"acknowledged_seq\":"
                    + memoryWrite.get("commit_seq") + "}";
            object(client.ackOutbox("sdk-java-outbox-1", ack));
        }

        try (CogniviumClient unauthorized = new CogniviumClient(builder(arguments, "wrong-token").build())) {
            try {
                unauthorized.query("{\"cypher\":\"RETURN 1\"}");
                throw new AssertionError("unauthorized query succeeded");
            } catch (ApiException failure) {
                equal("UNAUTHORIZED", failure.getCode(), "authorization error");
            }
        }
    }

    private static ClientConfig.Builder builder(String[] arguments, String token) {
        ClientConfig.Builder builder = ClientConfig.builder(arguments[0], token)
                .allowInsecureLoopback(arguments[0].startsWith("http://"));
        if (arguments.length == 6) {
            builder.serverCAFile(arguments[2]).clientCertificateFile(arguments[3])
                    .clientPrivateKeyFile(arguments[4]).serverName(arguments[5]);
        }
        return builder;
    }

    private static Map<String, Object> object(Response response) throws ClientException {
        return JsonObjectParser.parse(response.getBodyUtf8());
    }

    private static void contains(String actual, String expected, String name) {
        if (!actual.contains(expected)) {
            throw new AssertionError(name + ": expected " + expected + " in " + actual);
        }
    }

    private static void equal(Object expected, Object actual, String name) {
        if (expected == null ? actual != null : !expected.equals(actual)) {
            throw new AssertionError(name + ": expected " + expected + ", got " + actual);
        }
    }
}
