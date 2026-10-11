package io.cogniviumdb;

import java.math.BigInteger;

public final class RetentionTerminalProgress {
    private final BigInteger quarantined,bytes,pending;
    RetentionTerminalProgress(BigInteger count,BigInteger size,BigInteger debt) { quarantined=count;bytes=size;pending=debt; }
    public BigInteger quarantined() { return quarantined; }
    public BigInteger quarantinedBytes() { return bytes; }
    public BigInteger physicalPending() { return pending; }
}
