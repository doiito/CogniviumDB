package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/** Pure bounded commands/proofs; the existing transport owns deadlines and errors. */
final class RetentionCatchUpCodec {
    private static final String[] NONE = new String[0];
    private RetentionCatchUpCodec() {}
    static String session(String value) throws ClientException {
        if (value == null || !value.matches("[0-9a-f]{32}")) { throw RawJsonObject.invalid(); }
        return value;
    }
    static byte[] prepare(RetentionCatchUpRequest request) throws ClientException {
        if (request == null) { throw RawJsonObject.invalid(); }
        return ("{\"generation\":" + RetentionCodec.generation(request.generation()) + ",\"limits\":"
            + RetentionLimitsCodec.switchLimits(request.limits()) + "}").getBytes(StandardCharsets.UTF_8);
    }
    static byte[] command(RetentionCatchUpSessionRequest request) throws ClientException {
        if (request == null) { throw RawJsonObject.invalid(); }
        return ("{\"session\":\"" + session(request.session()) + "\"}").getBytes(StandardCharsets.UTF_8);
    }
    static byte[] switchCommand(RetentionCatchUpSessionSwitchRequest request, boolean rollback) throws ClientException {
        if (request == null) { throw RawJsonObject.invalid(); }
        BigInteger expected = request.expectedActive();
        if (expected == null) { if (rollback) { throw RawJsonObject.invalid(); } }
        else { RetentionCodec.generation(expected); }
        return ("{\"session\":\"" + session(request.session()) + "\",\"expected_active\":" + expected + "}").getBytes(StandardCharsets.UTF_8);
    }
    private static BigInteger number(Map<String,Object> item, String field) { return (BigInteger) item.get(field); }
    static RetentionCatchUpResponse observation(Object value) throws ClientException {
        Map<String,Object> item = RetentionCodec.object(value,
            new String[] {"generation","base_seq","catalog_revision","observed_head","checked_artifacts","checked_dependencies","checked_pages","checked_bytes","examined_commits","applied_commits","applied_mutations","examined_candidates","logical_io_bytes","device_read_bytes","device_write_bytes","device_metadata_operations"},
            NONE, new String[] {"full_artifact"}, new String[] {"state"});
        RetentionLifecycleState state = RetentionLifecycleState.parse(item.get("state"));
        BigInteger base = number(item,"base_seq"), head = number(item,"observed_head");
        BigInteger examined = number(item,"examined_commits"), work = examined.add(number(item,"applied_mutations"));
        if (number(item,"generation").signum() == 0 || state != RetentionLifecycleState.READY
                && state != RetentionLifecycleState.ACTIVE && state != RetentionLifecycleState.RETIRED
                || !Boolean.TRUE.equals(item.get("full_artifact")) || number(item,"checked_artifacts").signum() == 0
                || number(item,"device_write_bytes").signum() != 0 || base.compareTo(head) > 0
                || !head.subtract(base).equals(examined) || number(item,"applied_commits").compareTo(examined) > 0
                || work.compareTo(RetentionCodec.U64_MAX) > 0 || work.compareTo(number(item,"examined_candidates")) > 0) {
            throw RetentionCodec.protocol();
        }
        return new RetentionCatchUpResponse(item,state);
    }
    static RetentionCatchUpSessionResponse response(byte[] body, String expectedSession, RetentionCatchUpRequest request) throws ClientException {
        Map<String,Object> item = RetentionCodec.object(RetentionProofCodec.exact(body,4096),NONE,NONE,NONE,new String[] {"session","observation"});
        if (!(item.get("session") instanceof String)) { throw RetentionCodec.protocol(); }
        String token;
        try { token = session((String)item.get("session")); } catch (ClientException error) { throw RetentionCodec.protocol(); }
        if (expectedSession != null && !token.equals(expectedSession)) { throw RetentionCodec.protocol(); }
        RetentionCatchUpResponse proof = observation(item.get("observation"));
        if (request != null && (!proof.generation().equals(request.generation())
                || proof.examinedCandidates().compareTo(request.limits().maximumCandidates()) > 0
                || proof.logicalIoBytes().compareTo(request.limits().maximumLogicalIoBytes()) > 0
                || proof.deviceReadBytes().compareTo(request.limits().maximumDeviceIoBytes()) > 0
                || proof.deviceMetadataOperations().compareTo(request.limits().maximumMetadataOperations()) > 0)) { throw RetentionCodec.protocol(); }
        return new RetentionCatchUpSessionResponse(token,proof);
    }
    static RetentionCatchUpResponse refresh(byte[] body) throws ClientException {
        RetentionCatchUpResponse proof = observation(RetentionProofCodec.exact(body,4096));
        if (proof.state() != RetentionLifecycleState.ACTIVE) { throw RetentionCodec.protocol(); }
        return proof;
    }
    static RetentionCatchUpCancelled cancel(byte[] body) throws ClientException {
        Map<String,Object> item = RetentionCodec.object(RetentionProofCodec.exact(body,4096),NONE,NONE,new String[] {"released"},NONE);
        if (!Boolean.TRUE.equals(item.get("released"))) { throw RetentionCodec.protocol(); }
        return new RetentionCatchUpCancelled();
    }
    static RetentionWriteResponse switched(byte[] body, RetentionCatchUpSessionSwitchRequest request) throws ClientException {
        RetentionWriteResponse receipt = RetentionWriteCodec.receipt(body,RetentionLifecycleState.ACTIVE,null);
        if (receipt.generation().equals(request.expectedActive())) { throw RetentionCodec.protocol(); }
        return receipt;
    }
}
