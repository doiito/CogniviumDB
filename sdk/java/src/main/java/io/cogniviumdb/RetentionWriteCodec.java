package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/** Pure management codec. Network lifecycle and limits remain in CogniviumClient. */
final class RetentionWriteCodec {
    private static final String[] NONE = new String[0];
    private RetentionWriteCodec() {}
    static void options(RequestOptions options) throws ClientException {
        if (options == null) { throw RawJsonObject.invalid(); }
        String key = options.idempotencyKey();
        if (key == null || key.isEmpty() || key.length() > 512 || !key.trim().equals(key)) { throw RawJsonObject.invalid(); }
        for (int index = 0; index < key.length(); index++) {
            char value = key.charAt(index);
            if (value < 32 || value >= 127) { throw RawJsonObject.invalid(); }
        }
    }
    private static void deadline(int value, int maximum) throws ClientException {
        if (value < 1 || value > maximum) { throw RawJsonObject.invalid(); }
    }
    static byte[] register(RetentionRegisterRequest request) throws ClientException {
        if (request == null || request.provider() == null || request.provider().length() > 128
                || !request.provider().matches("[A-Za-z0-9_.-]+")) { throw RawJsonObject.invalid(); }
        deadline(request.deadlineMillis(), 30000);
        RawJsonObject.validate(request.optionsJson());
        byte[] body = ("{\"provider\":\"" + request.provider() + "\",\"options\":" + request.optionsJson()
                + ",\"deadline_ms\":" + request.deadlineMillis() + "}").getBytes(StandardCharsets.UTF_8);
        if (body.length > 66048) { throw RawJsonObject.invalid(); }
        return body;
    }
    static byte[] build(RetentionBuildRequest request) throws ClientException {
        if (request == null) { request = RetentionBuildRequest.defaults(); }
        deadline(request.deadlineMillis(), 604800000);
        StringBuilder body = new StringBuilder("{\"deadline_ms\":").append(request.deadlineMillis());
        for (Map.Entry<String, BigInteger> limit : request.limits().entrySet()) {
            BigInteger value = limit.getValue();
            if (value == null || value.signum() < 0 || value.compareTo(RetentionCodec.U64_MAX) > 0
                    || value.signum() == 0 && !"maximum_external_scratch_bytes".equals(limit.getKey())) { throw RawJsonObject.invalid(); }
            body.append(",\"").append(limit.getKey()).append("\":").append(value);
        }
        return body.append('}').toString().getBytes(StandardCharsets.UTF_8);
    }
    static byte[] fail(RetentionFailRequest request) throws ClientException {
        if (request == null || request.failureCode() == null || request.failureCode().length() > 64
                || !request.failureCode().matches("[A-Z][A-Z0-9_]*")) { throw RawJsonObject.invalid(); }
        deadline(request.deadlineMillis(), 30000);
        return ("{\"failure_code\":\"" + request.failureCode() + "\",\"deadline_ms\":" + request.deadlineMillis()
                + "}").getBytes(StandardCharsets.UTF_8);
    }
    private static Map<String, Object> exact(byte[] body) throws ClientException {
        if (body.length > 2048) { throw RetentionCodec.protocol(); }
        // Syntax-only check also excludes non-ASCII hexadecimal escapes accepted by Character.digit.
        try { RawJsonObject.validate(CogniviumClient.decodeUtf8(body)); }
        catch (ClientException error) { throw RetentionCodec.protocol(); }
        return JsonObjectParser.parseExact(body);
    }
    private static boolean whitespace(int value) {
        return Character.isWhitespace(value) || Character.isSpaceChar(value) || value == 0x85;
    }
    static RetentionWriteResponse receipt(byte[] body, RetentionLifecycleState expected, BigInteger generation) throws ClientException {
        Map<String, Object> item = RetentionCodec.object(exact(body), new String[] {"generation", "commit_seq"},
                NONE, new String[] {"idempotent_replay"}, new String[] {"state", "trace_id"});
        BigInteger id = (BigInteger) item.get("generation"), commit = (BigInteger) item.get("commit_seq");
        Object trace = item.get("trace_id");
        if (id.signum() == 0 || commit.signum() == 0 || !expected.wireValue().equals(item.get("state"))
                || generation != null && !generation.equals(id) || !(trace instanceof String)) { throw RetentionCodec.protocol(); }
        String text = (String) trace;
        if (text.isEmpty() || text.getBytes(StandardCharsets.UTF_8).length > 128 || whitespace(text.codePointAt(0))
                || whitespace(text.codePointBefore(text.length()))) { throw RetentionCodec.protocol(); }
        for (int index = 0; index < text.length(); index++) {
            char value = text.charAt(index); if (value < 32 || value == 127) { throw RetentionCodec.protocol(); }
        }
        return new RetentionWriteResponse(id, expected, commit, text, ((Boolean) item.get("idempotent_replay")).booleanValue());
    }
    static RetentionBuildProgress progress(String raw) throws ClientException {
        if (raw == null) { return null; }
        byte[] bytes;
        try { bytes = RawJsonObject.utf8(raw, 2048); } catch (ClientException error) { throw RetentionCodec.protocol(); }
        Map<String, Object> item = RetentionCodec.object(exact(bytes), new String[] {"version", "recovered_publication_bytes"},
                new String[] {"remaining_candidates", "remaining_logical_io_bytes"}, NONE, new String[] {"io"});
        if (!BigInteger.ONE.equals(item.get("version"))) { throw RetentionCodec.protocol(); }
        RetentionBuildIoProgress io = null;
        if (item.get("io") != null) {
            Map<String, Object> values = RetentionCodec.object(item.get("io"), new String[] {"admitted_data_bytes", "data_operations",
                    "completed_data_bytes", "completed_read_bytes", "completed_write_bytes", "completed_unclassified_bytes",
                    "metadata_operations", "bootstrap_metadata_operations", "failed_operations", "cancelled_operations"}, NONE, NONE, NONE);
            io = new RetentionBuildIoProgress(values);
        }
        return new RetentionBuildProgress((BigInteger) item.get("recovered_publication_bytes"), io,
                (BigInteger) item.get("remaining_candidates"), (BigInteger) item.get("remaining_logical_io_bytes"));
    }
}
