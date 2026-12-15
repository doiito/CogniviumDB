package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Complete immutable-base proof. Does not certify current overlay or whole database. */
public final class RetentionScrubResponse {
    private final Map<String, Object> values;
    private final RetentionLifecycleState state;
    RetentionScrubResponse(Map<String, Object> source, RetentionLifecycleState lifecycle) {
        values = Collections.unmodifiableMap(new LinkedHashMap<String, Object>(source));
        state = lifecycle;
    }
    public BigInteger generation() { return (BigInteger) values.get("generation"); }
    public RetentionLifecycleState state() { return state; }
    public BigInteger baseSeq() { return (BigInteger) values.get("base_seq"); }
    public BigInteger catalogRevision() { return (BigInteger) values.get("catalog_revision"); }
    public String scope() { return "base_artifact"; }
    public boolean fullArtifact() { return true; }
    public BigInteger checkedArtifacts() { return (BigInteger) values.get("checked_artifacts"); }
    public BigInteger checkedDependencies() { return (BigInteger) values.get("checked_dependencies"); }
    public BigInteger checkedPages() { return (BigInteger) values.get("checked_pages"); }
    public BigInteger checkedBytes() { return (BigInteger) values.get("checked_bytes"); }
    public BigInteger examinedCandidates() { return (BigInteger) values.get("examined_candidates"); }
    public BigInteger logicalIoBytes() { return (BigInteger) values.get("logical_io_bytes"); }
    public BigInteger deviceReadBytes() { return (BigInteger) values.get("device_read_bytes"); }
    public BigInteger deviceWriteBytes() { return (BigInteger) values.get("device_write_bytes"); }
    public BigInteger deviceMetadataOperations() { return (BigInteger) values.get("device_metadata_operations"); }
}
