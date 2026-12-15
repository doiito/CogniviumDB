package io.cogniviumdb;

import java.math.BigInteger;

/** Explicit consumer process for a signed Query audit router fixture. */
public final class QueryAuditLiveTest {
    private QueryAuditLiveTest() {}

    private static void require(boolean condition, String name) {
        if (!condition) { throw new AssertionError(name); }
    }
    private static CogniviumClient client(String url, String token) throws ClientException {
        return new CogniviumClient(ClientConfig.builder(url, token)
                .allowInsecureLoopback(url.startsWith("http://")).build());
    }
    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 4) { throw new AssertionError("router, auditor, foreign and reader credentials required"); }
        QueryAuditReadRequest request = QueryAuditReadRequest.defaults().withMaxRows(1);
        try (CogniviumClient auditor = client(arguments[0], arguments[1])) {
            QueryAuditReadPage first = auditor.queryAuditHistory(request, "tenant-a");
            require(first.entries().size() == 1 && first.nextAfterSeq() != null, "first signed page");
            require(BigInteger.ONE.equals(first.entries().get(0).page().ruleStamp().generation()), "signed rule generation");
            QueryAuditReadPage second = auditor.queryAuditHistory(request.withThroughSeq(first.throughSeq())
                    .withAfterSeq(first.nextAfterSeq()), "tenant-a");
            require(second.entries().size() == 1 && second.nextAfterSeq() != null, "second signed page");
            require(second.entries().get(0).audit().commitSeq().compareTo(first.entries().get(0).audit().commitSeq()) > 0,
                    "audit sequence advances");
            require(second.entries().get(0).page().ruleStamp().digest().equals(first.entries().get(0).page().ruleStamp().digest()),
                    "rule stamp stays fixed");
            QueryAuditReadPage terminal = auditor.queryAuditHistory(request.withThroughSeq(first.throughSeq())
                    .withAfterSeq(second.nextAfterSeq()), "tenant-a");
            require(terminal.entries().isEmpty() && terminal.nextAfterSeq() == null, "empty terminal page");
            try {
                auditor.queryAuditHistory(request, "tenant-b");
                throw new AssertionError("mismatched tenant accepted");
            } catch (ClientException error) {
                require(error.getKind() == ClientException.Kind.PROTOCOL, "mismatched tenant protocol error");
            }
        }
        try (CogniviumClient foreign = client(arguments[0], arguments[2])) {
            require(foreign.queryAuditHistory(request, "tenant-b").entries().isEmpty(), "foreign tenant isolation");
        }
        try (CogniviumClient reader = client(arguments[0], arguments[3])) {
            try {
                reader.queryAuditHistory(request, "tenant-a");
                throw new AssertionError("reader without audit.read accepted");
            } catch (ApiException error) {
                require(error.getStatus() == 403, "reader rejected with 403");
            }
        }
        System.out.println("JAVA QUERY AUDIT LIVE PASS");
    }
}
