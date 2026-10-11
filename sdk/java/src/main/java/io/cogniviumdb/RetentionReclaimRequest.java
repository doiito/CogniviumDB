package io.cogniviumdb;

import java.math.BigInteger;
import java.util.List;

public final class RetentionReclaimRequest {
    private final RetentionTerminalParameters parameters;
    private final BigInteger grace;
    private final RetentionInspectionLimits limits;
    public RetentionReclaimRequest(List<BigInteger> generations,BigInteger expectedCatalogRevision) throws ClientException {
        this(new RetentionTerminalParameters(generations,expectedCatalogRevision),BigInteger.ONE,RetentionInspectionLimits.defaults());
    }
    private RetentionReclaimRequest(RetentionTerminalParameters values,BigInteger age,RetentionInspectionLimits budgets) {
        parameters=values; grace=age; limits=budgets;
    }
    public RetentionReclaimRequest withMinimumRetiredCommits(BigInteger value) { return new RetentionReclaimRequest(parameters,value,limits); }
    public RetentionReclaimRequest withLimits(RetentionInspectionLimits value) { return new RetentionReclaimRequest(parameters,grace,value); }
    public List<BigInteger> generations() { return parameters.generations; }
    public BigInteger expectedCatalogRevision() { return parameters.revision; }
    public BigInteger minimumRetiredCommits() { return grace; }
    public RetentionInspectionLimits limits() { return limits; }
    public String toJson() throws ClientException {
        RetentionCodec.generation(grace);
        return RetentionReclamationCodec.command(parameters,grace,limits);
    }
    public static RetentionReclaimRequest fromJson(String text) throws ClientException {
        RetentionReclamationCodec.Decoded value=RetentionReclamationCodec.decode(text,true);
        return new RetentionReclaimRequest(value.parameters,value.grace,value.limits);
    }
}
