package io.cogniviumdb;

import java.math.BigInteger;

public final class RetentionBuildProgress {
    private final BigInteger recoveredPublicationBytes;
    private final RetentionBuildIoProgress io;
    private final BigInteger remainingCandidates;
    private final BigInteger remainingLogicalIoBytes;
    RetentionBuildProgress(BigInteger recovered, RetentionBuildIoProgress io, BigInteger candidates, BigInteger logical) {
        recoveredPublicationBytes = recovered; this.io = io; remainingCandidates = candidates; remainingLogicalIoBytes = logical;
    }
    public int version() { return 1; }
    public BigInteger recoveredPublicationBytes() { return recoveredPublicationBytes; }
    public RetentionBuildIoProgress io() { return io; }
    public BigInteger remainingCandidates() { return remainingCandidates; }
    public BigInteger remainingLogicalIoBytes() { return remainingLogicalIoBytes; }
}
