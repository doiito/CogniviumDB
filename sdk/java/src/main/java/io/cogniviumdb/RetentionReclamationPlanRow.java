package io.cogniviumdb;

import java.math.BigInteger;

public final class RetentionReclamationPlanRow {
    private final BigInteger generation,retiredAt,artifactBytes;
    private final RetentionLifecycleState state;
    private final RetentionReclamationDisposition disposition;
    RetentionReclamationPlanRow(BigInteger id,RetentionLifecycleState lifecycle,BigInteger retired,BigInteger bytes,RetentionReclamationDisposition value) {
        generation=id;state=lifecycle;retiredAt=retired;artifactBytes=bytes;disposition=value;
    }
    public BigInteger generation() { return generation; }
    public RetentionLifecycleState state() { return state; }
    public BigInteger retiredAt() { return retiredAt; }
    public BigInteger artifactBytes() { return artifactBytes; }
    public RetentionReclamationDisposition disposition() { return disposition; }
}
