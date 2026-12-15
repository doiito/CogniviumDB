package io.cogniviumdb;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/** Immutable initial command; retain it for explicit original-key confirmation. */
public final class RetentionCatchUpRequest {
    private final BigInteger generation;
    private final RetentionSwitchLimits limits;
    public RetentionCatchUpRequest(BigInteger generation) { this(generation, RetentionSwitchLimits.defaults()); }
    private RetentionCatchUpRequest(BigInteger generation, RetentionSwitchLimits limits) {
        this.generation = generation; this.limits = limits;
    }
    public static RetentionCatchUpRequest forGeneration(String generation) throws ClientException {
        return new RetentionCatchUpRequest(RetentionCodec.generation(generation));
    }
    public RetentionCatchUpRequest withLimits(RetentionSwitchLimits value) { return new RetentionCatchUpRequest(generation, value); }
    public BigInteger generation() { return generation; }
    public RetentionSwitchLimits limits() { return limits; }
    public String toJson() throws ClientException { return new String(RetentionCatchUpCodec.prepare(this), StandardCharsets.UTF_8); }
    public static RetentionCatchUpRequest fromJson(String raw) throws ClientException {
        try {
            Map<String,Object> item = RetentionCodec.object(RetentionProofCodec.exact(RawJsonObject.utf8(raw,4096),4096),
                new String[] {"generation"}, new String[0], new String[0], new String[] {"limits"});
            RetentionCatchUpRequest request = new RetentionCatchUpRequest(RetentionCodec.generation((BigInteger)item.get("generation")))
                .withLimits(RetentionLimitsCodec.switchLimits(item.get("limits")));
            request.toJson();
            return request;
        } catch (ClientException error) { throw RawJsonObject.invalid(); }
    }
}
