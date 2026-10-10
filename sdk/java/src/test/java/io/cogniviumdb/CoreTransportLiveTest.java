package io.cogniviumdb;

/** Reuses the original core SDK oracle, then checks durable reads after TERM restart. */
public final class CoreTransportLiveTest {
    private CoreTransportLiveTest() {}
    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 3) { throw new AssertionError("phase, base URL and fixture path required"); }
        if ("before".equals(arguments[0])) {
            ClientE2eTest.main(new String[] {arguments[1], "owner-key"});
        } else if ("after".equals(arguments[0])) {
            try (CogniviumClient client = new CogniviumClient(ClientConfig.builder(arguments[1],"owner-key")
                    .allowInsecureLoopback(true).build())) {
                contains(client.getResource("sdk-java-resource",null),"sdk-java-resource");
                contains(client.listMemories("sdk-java-agent"),"sdk-java-memory");
                contains(client.searchMemories("{\"agent_id\":\"sdk-java-agent\"}"),"sdk-java-memory");
                contains(client.outbox("sdk-java-recovery-observer",null,Integer.valueOf(100)),"sdk-java-resource");
            }
        } else { throw new AssertionError("unknown phase"); }
        System.out.println("RETENTION JAVA CORE TRANSPORT " + arguments[0] + " PASS");
    }
    private static void contains(Response response, String expected) {
        if (!response.getBodyUtf8().contains(expected)) { throw new AssertionError("core durable response missing expected ID"); }
    }
}
