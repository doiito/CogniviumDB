package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Immutable complete artifact plus suffix observation, not whole-database health. */
public final class RetentionCatchUpResponse {
    private final Map<String,Object> values;
    private final RetentionLifecycleState state;
    RetentionCatchUpResponse(Map<String,Object> source, RetentionLifecycleState state) {
        values = Collections.unmodifiableMap(new LinkedHashMap<String,Object>(source));
        this.state = state;
    }
    public RetentionLifecycleState state() { return state; }
    public boolean fullArtifact() { return true; }
    public BigInteger generation() { return (BigInteger) values.get("generation"); }
    public BigInteger baseSeq() { return (BigInteger) values.get("base_seq"); }
    public BigInteger catalogRevision() { return (BigInteger) values.get("catalog_revision"); }
    public BigInteger observedHead() { return (BigInteger) values.get("observed_head"); }
    public BigInteger checkedArtifacts() { return (BigInteger) values.get("checked_artifacts"); }
    public BigInteger checkedDependencies() { return (BigInteger) values.get("checked_dependencies"); }
    public BigInteger checkedPages() { return (BigInteger) values.get("checked_pages"); }
    public BigInteger checkedBytes() { return (BigInteger) values.get("checked_bytes"); }
    public BigInteger examinedCommits() { return (BigInteger) values.get("examined_commits"); }
    public BigInteger appliedCommits() { return (BigInteger) values.get("applied_commits"); }
    public BigInteger appliedMutations() { return (BigInteger) values.get("applied_mutations"); }
    public BigInteger examinedCandidates() { return (BigInteger) values.get("examined_candidates"); }
    public BigInteger logicalIoBytes() { return (BigInteger) values.get("logical_io_bytes"); }
    public BigInteger deviceReadBytes() { return (BigInteger) values.get("device_read_bytes"); }
    public BigInteger deviceWriteBytes() { return (BigInteger) values.get("device_write_bytes"); }
    public BigInteger deviceMetadataOperations() { return (BigInteger) values.get("device_metadata_operations"); }
}
