package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

public final class RetentionBuildIoProgress {
    private final Map<String, Object> values;
    RetentionBuildIoProgress(Map<String, Object> source) {
        values = Collections.unmodifiableMap(new LinkedHashMap<String, Object>(source));
    }
    public BigInteger admittedDataBytes() { return (BigInteger) values.get("admitted_data_bytes"); }
    public BigInteger dataOperations() { return (BigInteger) values.get("data_operations"); }
    public BigInteger completedDataBytes() { return (BigInteger) values.get("completed_data_bytes"); }
    public BigInteger completedReadBytes() { return (BigInteger) values.get("completed_read_bytes"); }
    public BigInteger completedWriteBytes() { return (BigInteger) values.get("completed_write_bytes"); }
    public BigInteger completedUnclassifiedBytes() { return (BigInteger) values.get("completed_unclassified_bytes"); }
    public BigInteger metadataOperations() { return (BigInteger) values.get("metadata_operations"); }
    public BigInteger bootstrapMetadataOperations() { return (BigInteger) values.get("bootstrap_metadata_operations"); }
    public BigInteger failedOperations() { return (BigInteger) values.get("failed_operations"); }
    public BigInteger cancelledOperations() { return (BigInteger) values.get("cancelled_operations"); }
}
