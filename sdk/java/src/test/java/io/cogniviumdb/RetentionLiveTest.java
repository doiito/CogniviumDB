package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;

/** Actual SDK process invoked by the Rust daemon fixture; not a protocol mock. */
public final class RetentionLiveTest {
    private RetentionLiveTest() {}
    private static void require(boolean condition, String message) {
        if (!condition) { throw new AssertionError(message); }
    }
    private static CogniviumClient client(String base, String key) throws ClientException {
        return new CogniviumClient(ClientConfig.builder(base,key).allowInsecureLoopback(true).requestTimeoutMillis(5000).build());
    }
    private static void api(ApiException error, int status, String code) {
        require(error.getStatus()==status && code.equals(error.getCode()) && !error.isRetryable(),"API failure");
    }
    public static void main(String[] arguments) throws Exception {
        require(arguments.length==3,"phase/base/cursor required");
        String phase=arguments[0], base=arguments[1];
        Path path=Paths.get(arguments[2]);
        try (CogniviumClient client=client(base,"read-key")) {
            if ("before".equals(phase)) {
                RetentionGenerationsResponse page=client.retentionGenerations(RetentionGenerationsRequest.defaults().withLimit(1));
                require(BigInteger.valueOf(3).equals(page.revision()) && page.rows().size()==1
                        && BigInteger.ONE.equals(page.rows().get(0).generation()) && page.continuation()!=null,"first page");
                RetentionGenerationsResponse next=client.retentionGenerations(
                        RetentionGenerationsRequest.defaults().withContinuation(page.continuation()));
                require(next.rows().size()==2 && BigInteger.valueOf(2).equals(next.rows().get(0).generation())
                        && BigInteger.valueOf(3).equals(next.rows().get(1).generation()) && next.continuation()==null,"next page");
                require(BigInteger.valueOf(3).equals(client.retentionGeneration("3",null).generation()),"get");
                RetentionHealthResponse health=client.retentionHealth(null);
                require(BigInteger.valueOf(3).equals(health.totalGenerations()) && BigInteger.valueOf(3).equals(health.building()),"health");
                RetentionGenerationsResponse empty=client.retentionGenerations(RetentionGenerationsRequest.defaults()
                        .withState(RetentionLifecycleState.RETIRED).withMaximumExamined(1));
                require(empty.rows().isEmpty() && empty.examined()==1 && empty.continuation()!=null,"empty filter");
                try (CogniviumClient denied=client(base,"tenant-owner")) {
                    try { denied.retentionHealth(null);throw new AssertionError("permission bypass"); }
                    catch (ApiException error) { api(error,403,"FORBIDDEN"); }
                }
                Files.write(path,page.continuation().getBytes(StandardCharsets.UTF_8),StandardOpenOption.CREATE_NEW,StandardOpenOption.WRITE);
            } else if ("after".equals(phase)) {
                require(Files.size(path)>0 && Files.size(path)<=512,"saved cursor bound");
                String cursor=new String(Files.readAllBytes(path),StandardCharsets.UTF_8);
                try {
                    client.retentionGenerations(RetentionGenerationsRequest.defaults().withContinuation(cursor));
                    throw new AssertionError("prior process cursor accepted");
                } catch (ApiException error) { api(error,409,"RETENTION_CATALOG_CURSOR"); }
                require(BigInteger.valueOf(3).equals(client.retentionHealth(null).catalogRevision()),"restart revision");
            } else { throw new AssertionError("unknown phase"); }
        }
        System.out.println("ACTUAL JAVA RETENTION " + phase + " PASS");
    }
}
