package io.cogniviumdb;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class GrpcQueryContractTest {
    private GrpcQueryContractTest() {}

    public static void main(String[] arguments) throws Exception {
        canonicalQueryIsSnapshotted();
        invalidQueryValuesAreRejected();
        strictPageJSONPreservesPrecisionAndIsImmutable();
        streamOptionsAreBoundedAndImmutable();
        serverErrorsAreLowCardinality();
        System.out.println("JAVA GRPC QUERY CONTRACT PASS");
    }

    private static void canonicalQueryIsSnapshotted() throws Exception {
        ArrayList<Object> values = new ArrayList<Object>();
        values.add(new BigInteger("9223372036854775808"));
        LinkedHashMap<String, Object> query = new LinkedHashMap<String, Object>();
        query.put("z", values);
        query.put("a", new BigDecimal("1.2500"));
        byte[] encoded = GrpcJson.encodeQuery(query);
        values.add("late mutation");
        query.put("secret", "late mutation");
        require(new String(encoded, StandardCharsets.UTF_8)
                .equals("{\"a\":1.2500,\"z\":[9223372036854775808]}"),
                "canonical query snapshot");
    }

    private static void invalidQueryValuesAreRejected() throws Exception {
        rejectQuery(null);
        rejectQuery(single("value", Double.NaN));
        rejectQuery(single("value", Double.POSITIVE_INFINITY));
        rejectQuery(single("value", new Object()));
        rejectQuery(single("value", "\ud800"));
        rejectQuery(single("value", new BigInteger(repeat('9', 129))));
    }

    private static void strictPageJSONPreservesPrecisionAndIsImmutable() throws Exception {
        byte[] body = ("{\"mode\":\"execute\",\"snapshot_seq\":7,"
                + "\"valid_time\":1,\"rows\":[{\"integer\":9223372036854775808,"
                + "\"decimal\":1.2500}],\"continuation\":null,\"complete\":true}")
                .getBytes(StandardCharsets.UTF_8);
        QueryPage page = GrpcJson.decodePage(body, 4096);
        require(page.isComplete() && page.getContinuation() == null
                && page.getRows().size() == 1, "page shape");
        @SuppressWarnings("unchecked")
        Map<String, Object> row = (Map<String, Object>) page.getRows().get(0);
        require(row.get("integer").equals(new BigInteger("9223372036854775808")),
                "integer precision");
        require(row.get("decimal").equals(new BigDecimal("1.2500")),
                "decimal precision");
        rejectMutation(page.getRows());
        rejectMapMutation(row);
        rejectPage("{\"rows\":[],\"rows\":[],\"continuation\":null,\"complete\":true}");
        rejectPage("{\"rows\":[],\"continuation\":null,\"complete\":false}");
        rejectPage("{\"rows\":[],\"continuation\":null,\"complete\":true} trailing");
    }

    private static void streamOptionsAreBoundedAndImmutable() throws Exception {
        GrpcClientOptions client = GrpcClientOptions.builder()
                .maxConcurrentStreams(7).closeTimeoutMillis(1234).build();
        require(client.getMaxConcurrentStreams() == 7
                && client.getCloseTimeoutMillis() == 1234, "client options");
        GrpcStreamOptions stream = GrpcStreamOptions.builder()
                .purpose("research").workspace("space-a").pageRows(7)
                .execution(QueryExecution.STREAMING).maxPages(8).maxRows(9)
                .maxStreamBytes(4096).timeoutMillis(1234).build();
        require(stream.getPageRows() == 7 && stream.getExecution() == QueryExecution.STREAMING
                && stream.getMaxPages() == 8 && stream.getMaxRows() == 9
                && stream.getMaxStreamBytes() == 4096 && stream.getTimeoutMillis() == 1234,
                "stream options");
        ClientConfig smallPage = ClientConfig.builder(
                "https://db.example:8443", "secret-token")
                .maxResponseBytes(1024).build();
        GrpcPreparedRequest cumulative = GrpcPreparedRequest.prepare(smallPage,
                single("cypher", "RETURN 1"), GrpcStreamOptions.builder()
                        .maxStreamBytes(4096).build());
        require(cumulative.maximumPageBytes() == 1024
                && cumulative.maximumStreamBytes() == 4096,
                "cumulative stream and single-page limits are independent");
        rejectOptions();
    }

    private static void serverErrorsAreLowCardinality() {
        GrpcServerException failure = new GrpcServerException(
                GrpcStatus.RESOURCE_EXHAUSTED, true, "QUERY_RESULT_MEMORY", null);
        require(failure.getStatus() == GrpcStatus.RESOURCE_EXHAUSTED && failure.isRetryable()
                && "QUERY_RESULT_MEMORY".equals(failure.getResourceCode())
                && failure.getMessage().equals(
                        "CogniviumDB gRPC RESOURCE_EXHAUSTED (QUERY_RESULT_MEMORY)"),
                "resource error");
        RuntimeException secret = new RuntimeException("internal-secret-diagnostic");
        failure = new GrpcServerException(GrpcStatus.UNAVAILABLE, true, null, secret);
        require(!failure.getMessage().contains("secret")
                && !failure.toString().contains("secret"), "diagnostic secrecy");
    }

    private static Map<String, Object> single(String key, Object value) {
        LinkedHashMap<String, Object> output = new LinkedHashMap<String, Object>();
        output.put(key, value);
        return output;
    }

    private static void rejectQuery(Map<String, Object> query) throws Exception {
        try {
            GrpcJson.encodeQuery(query);
            throw new AssertionError("invalid query accepted");
        } catch (ClientException expected) {
            require(expected.getKind() == ClientException.Kind.INVALID_REQUEST,
                    "query classification");
        }
    }

    private static void rejectPage(String value) throws Exception {
        try {
            GrpcJson.decodePage(value.getBytes(StandardCharsets.UTF_8), 4096);
            throw new AssertionError("invalid page accepted");
        } catch (ClientException expected) {
            require(expected.getKind() == ClientException.Kind.PROTOCOL,
                    "page classification");
        }
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static void rejectMutation(List<Object> values) {
        try {
            ((List) values).add("mutation");
            throw new AssertionError("page rows are mutable");
        } catch (UnsupportedOperationException expected) {
            // Expected.
        }
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static void rejectMapMutation(Map<String, Object> values) {
        try {
            ((Map) values).put("mutation", Boolean.TRUE);
            throw new AssertionError("page row is mutable");
        } catch (UnsupportedOperationException expected) {
            // Expected.
        }
    }

    private static void rejectOptions() throws Exception {
        List<OptionsFactory> factories = Arrays.asList(
                new OptionsFactory() {
                    public void build() throws Exception {
                        GrpcClientOptions.builder().maxConcurrentStreams(129).build();
                    }
                },
                new OptionsFactory() {
                    public void build() throws Exception {
                        GrpcStreamOptions.builder().purpose(" leading").build();
                    }
                },
                new OptionsFactory() {
                    public void build() throws Exception {
                        GrpcStreamOptions.builder().pageRows(4097).build();
                    }
                },
                new OptionsFactory() {
                    public void build() throws Exception {
                        GrpcStreamOptions.builder().execution(null).build();
                    }
                });
        for (OptionsFactory factory : factories) {
            try {
                factory.build();
                throw new AssertionError("invalid options accepted");
            } catch (ClientException expected) {
                require(expected.getKind() == ClientException.Kind.INVALID_REQUEST,
                        "options classification");
            }
        }
    }

    private static String repeat(char value, int count) {
        char[] output = new char[count];
        Arrays.fill(output, value);
        return new String(output);
    }

    private static void require(boolean value, String message) {
        if (!value) { throw new AssertionError(message); }
    }

    private interface OptionsFactory { void build() throws Exception; }
}
