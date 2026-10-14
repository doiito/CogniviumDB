package io.cogniviumdb;

import java.util.Map;

public final class ClientE2eTest {
    private ClientE2eTest() {}

    public static void main(String[] arguments) throws Exception {
        if (!(arguments.length == 2 || arguments.length == 6)) {
            throw new AssertionError("base URL, bearer token and optional TLS files/name are required");
        }
        try (CogniviumClient client = new CogniviumClient(builder(arguments, arguments[1]).build())) {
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
