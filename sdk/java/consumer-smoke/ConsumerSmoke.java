import io.cogniviumdb.GrpcClientOptions;
import io.cogniviumdb.GrpcStreamOptions;
import io.cogniviumdb.QueryExecution;

public final class ConsumerSmoke {
    private ConsumerSmoke() {}

    public static void main(String[] arguments) throws Exception {
        GrpcClientOptions client = GrpcClientOptions.builder()
                .maxConcurrentStreams(7).closeTimeoutMillis(1234).build();
        GrpcStreamOptions stream = GrpcStreamOptions.builder()
                .purpose("research").workspace("space-a").pageRows(9)
                .execution(QueryExecution.AUTO).maxPages(11).maxRows(13)
                .maxStreamBytes(4096).timeoutMillis(1234).build();
        if (client.getMaxConcurrentStreams() != 7
                || client.getCloseTimeoutMillis() != 1234
                || stream.getExecution() != QueryExecution.AUTO
                || stream.getPageRows() != 9
                || !"research".equals(stream.getPurpose())) {
            throw new AssertionError("Java SDK packaged API smoke failed");
        }
        System.out.println("JAVA SDK OFFLINE CONSUMER PASS");
    }
}
