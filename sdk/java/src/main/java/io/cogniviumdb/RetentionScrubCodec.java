package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/** Fixed bounded codec; original transport lifecycle remains in CogniviumClient. */
final class RetentionScrubCodec {
    private static final String[] NONE = new String[0];
    private RetentionScrubCodec() {}
    static byte[] command(RetentionScrubRequest request) throws ClientException {
        RetentionInspectionLimits limits = request.limits();
        if (limits == null) { throw RawJsonObject.invalid(); }
        RetentionWriteCodec.deadline(limits.deadlineMillis(), 604800000);
        StringBuilder body = new StringBuilder("{\"limits\":{\"deadline_ms\":").append(limits.deadlineMillis());
        RetentionLimitsCodec.appendResources(body, limits.resources());
        return body.append("}}").toString().getBytes(StandardCharsets.UTF_8);
    }
    private static BigInteger number(Map<String, Object> item, String field) { return (BigInteger) item.get(field); }
    static RetentionScrubResponse proof(byte[] body, BigInteger generation, RetentionInspectionLimits limits) throws ClientException {
        Map<String, Object> item = RetentionCodec.object(RetentionProofCodec.exact(body),
                new String[] {"generation", "base_seq", "catalog_revision", "checked_artifacts", "checked_dependencies", "checked_pages",
                    "checked_bytes", "examined_candidates", "logical_io_bytes", "device_read_bytes", "device_write_bytes", "device_metadata_operations"},
                NONE, new String[] {"full_artifact"}, new String[] {"state", "scope"});
        RetentionLifecycleState state = RetentionLifecycleState.parse(item.get("state"));
        if (state != RetentionLifecycleState.READY && state != RetentionLifecycleState.ACTIVE && state != RetentionLifecycleState.RETIRED
                || !generation.equals(item.get("generation")) || !"base_artifact".equals(item.get("scope"))
                || !Boolean.TRUE.equals(item.get("full_artifact")) || number(item,"checked_artifacts").signum() == 0
                || number(item,"device_write_bytes").signum() != 0
                || number(item,"examined_candidates").compareTo(limits.maximumCandidates()) > 0
                || number(item,"logical_io_bytes").compareTo(limits.maximumLogicalIoBytes()) > 0
                || number(item,"device_read_bytes").compareTo(limits.maximumDeviceIoBytes()) > 0
                || number(item,"device_metadata_operations").compareTo(limits.maximumMetadataOperations()) > 0) { throw RetentionCodec.protocol(); }
        return new RetentionScrubResponse(item, state);
    }
}
