package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Map;

public final class EncryptedIndexE2eTest {
    private EncryptedIndexE2eTest() {}

    public static void main(String[] arguments) throws Exception {
        if (arguments.length != 2) {
            throw new AssertionError("base URL and token are required");
        }
        ClientConfig config = ClientConfig.builder(arguments[0], arguments[1])
                .allowInsecureLoopback(arguments[0].startsWith("http://"))
                .build();
        try (CogniviumClient client = new CogniviumClient(config)) {
            String request = "{\"index_id\":\"claim-fulltext\","
                    + "\"provider\":\"builtin.bm25.paged\",\"config\":{"
                    + "\"data_page_bytes\":16384,\"directory_leaf_bytes\":16384,"
                    + "\"max_document_metadata_bytes\":1048576,"
                    + "\"compression\":\"adaptive_lz4_fast\","
                    + "\"max_query_io_bytes\":67108864,\"max_query_candidates\":100000,"
                    + "\"max_apply_io_bytes\":4194304,\"max_buffered_build_bytes\":67108864,"
                    + "\"max_documents\":100000,\"max_positions_per_document\":100000}}";
            Map<String, Object> built = exact(
                    client.buildIndexGeneration("java-build-3", request));
            require(BigInteger.valueOf(3).equals(built.get("version")), "build generation");
            require(BigInteger.valueOf(4).equals(built.get("commit_seq")), "build commit");
            Map<String, Object> exact = exact(
                    client.indexGeneration("claim-fulltext", BigInteger.valueOf(3)));
            require(BigInteger.valueOf(3).equals(exact.get("generation")), "exact generation");
            require("ready".equals(exact.get("state")), "exact lifecycle");
        }
    }

    private static Map<String, Object> exact(Response response) throws Exception {
        require(response.getStatus() >= 200 && response.getStatus() < 300, "HTTP status");
        return JsonObjectParser.parseExact(response.getBody());
    }

    private static void require(boolean condition, String label) {
        if (!condition) {
            throw new AssertionError(label);
        }
    }
}
