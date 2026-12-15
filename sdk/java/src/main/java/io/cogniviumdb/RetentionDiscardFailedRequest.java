package io.cogniviumdb;

import java.math.BigInteger;
import java.util.List;

public final class RetentionDiscardFailedRequest {
    private final RetentionTerminalParameters parameters;
    private final RetentionInspectionLimits limits;
    public RetentionDiscardFailedRequest(List<BigInteger> generations,BigInteger expectedCatalogRevision) throws ClientException {
        this(new RetentionTerminalParameters(generations,expectedCatalogRevision),RetentionInspectionLimits.defaults());
    }
    private RetentionDiscardFailedRequest(RetentionTerminalParameters values,RetentionInspectionLimits budgets) {
        parameters=values; limits=budgets;
    }
    public RetentionDiscardFailedRequest withLimits(RetentionInspectionLimits value) { return new RetentionDiscardFailedRequest(parameters,value); }
    public List<BigInteger> generations() { return parameters.generations; }
    public BigInteger expectedCatalogRevision() { return parameters.revision; }
    public RetentionInspectionLimits limits() { return limits; }
    public String toJson() throws ClientException { return RetentionReclamationCodec.command(parameters,null,limits); }
    public static RetentionDiscardFailedRequest fromJson(String text) throws ClientException {
        RetentionReclamationCodec.Decoded value=RetentionReclamationCodec.decode(text,false);
        return new RetentionDiscardFailedRequest(value.parameters,value.limits);
    }
}
