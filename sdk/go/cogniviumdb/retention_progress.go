package cogniviumdb

// RetentionBuildProgress observes known details without replacing the API error.
func (failure *APIError) RetentionBuildProgress() (*RetentionBuildProgress, error) {
	if failure == nil {
		return nil, nil
	}
	raw, exists := failure.Details["retention_build_progress_v1"]
	if !exists {
		return nil, nil
	}
	if len(raw) == 0 || len(raw) > 2048 {
		return nil, retentionProtocol()
	}
	value, err := decodeExactJSON([]byte(raw))
	if err != nil {
		return nil, err
	}
	m, err := retentionObject(value, []string{"version", "recovered_publication_bytes"}, []string{"remaining_candidates", "remaining_logical_io_bytes"}, nil, []string{"io"})
	if err != nil || m["version"] != uint64(1) {
		return nil, retentionProtocol()
	}
	result := &RetentionBuildProgress{Version: 1, RecoveredPublicationBytes: m["recovered_publication_bytes"].(uint64),
		RemainingCandidates: nullableRetention(m, "remaining_candidates"), RemainingLogicalIOBytes: nullableRetention(m, "remaining_logical_io_bytes")}
	if m["io"] != nil {
		io, err := retentionObject(m["io"], []string{"admitted_data_bytes", "data_operations", "completed_data_bytes", "completed_read_bytes", "completed_write_bytes", "completed_unclassified_bytes", "metadata_operations", "bootstrap_metadata_operations", "failed_operations", "cancelled_operations"}, nil, nil, nil)
		if err != nil {
			return nil, err
		}
		result.IO = &RetentionBuildIOProgress{AdmittedDataBytes: io["admitted_data_bytes"].(uint64), DataOperations: io["data_operations"].(uint64),
			CompletedDataBytes: io["completed_data_bytes"].(uint64), CompletedReadBytes: io["completed_read_bytes"].(uint64), CompletedWriteBytes: io["completed_write_bytes"].(uint64),
			CompletedUnclassifiedBytes: io["completed_unclassified_bytes"].(uint64), MetadataOperations: io["metadata_operations"].(uint64), BootstrapMetadataOperations: io["bootstrap_metadata_operations"].(uint64),
			FailedOperations: io["failed_operations"].(uint64), CancelledOperations: io["cancelled_operations"].(uint64)}
	}
	return result, nil
}
