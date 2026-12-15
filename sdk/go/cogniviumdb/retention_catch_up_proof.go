package cogniviumdb

func parseRetentionCatchUpObservation(value any) (*RetentionCatchUpResponse, error) {
	m, err := retentionObject(value, []string{"generation", "base_seq", "catalog_revision", "observed_head", "checked_artifacts",
		"checked_dependencies", "checked_pages", "checked_bytes", "examined_commits", "applied_commits", "applied_mutations", "examined_candidates",
		"logical_io_bytes", "device_read_bytes", "device_write_bytes", "device_metadata_operations"}, nil, []string{"full_artifact"}, []string{"state"})
	if err != nil {
		return nil, err
	}
	state, ok := m["state"].(string)
	base, head := m["base_seq"].(uint64), m["observed_head"].(uint64)
	examined, mutations := m["examined_commits"].(uint64), m["applied_mutations"].(uint64)
	candidates := m["examined_candidates"].(uint64)
	if !ok || state != "ready" && state != "active" && state != "retired" || m["generation"].(uint64) == 0 ||
		!m["full_artifact"].(bool) || m["checked_artifacts"].(uint64) == 0 || m["device_write_bytes"].(uint64) != 0 ||
		base > head || head-base != examined || m["applied_commits"].(uint64) > examined || examined > candidates || mutations > candidates-examined {
		return nil, retentionProtocol()
	}
	return &RetentionCatchUpResponse{Generation: m["generation"].(uint64), State: RetentionLifecycleState(state),
		BaseSeq: base, CatalogRevision: m["catalog_revision"].(uint64), ObservedHead: head, FullArtifact: true,
		CheckedArtifacts: m["checked_artifacts"].(uint64), CheckedDependencies: m["checked_dependencies"].(uint64),
		CheckedPages: m["checked_pages"].(uint64), CheckedBytes: m["checked_bytes"].(uint64), ExaminedCommits: examined,
		AppliedCommits: m["applied_commits"].(uint64), AppliedMutations: mutations, ExaminedCandidates: candidates,
		LogicalIOBytes: m["logical_io_bytes"].(uint64), DeviceReadBytes: m["device_read_bytes"].(uint64),
		DeviceWriteBytes: 0, DeviceMetadataOperations: m["device_metadata_operations"].(uint64)}, nil
}
func catchUpExact(body []byte) (any, error) {
	if len(body) > 4096 {
		return nil, retentionProtocol()
	}
	return decodeExactJSON(body)
}
func parseRetentionCatchUpSession(body []byte, session string, request *RetentionCatchUpRequest) (*RetentionCatchUpSessionResponse, error) {
	value, err := catchUpExact(body)
	if err != nil {
		return nil, err
	}
	m, err := retentionObject(value, nil, nil, nil, []string{"session", "observation"})
	if err != nil {
		return nil, err
	}
	token, ok := m["session"].(string)
	if !ok || !validRetentionSession(token) || session != "" && token != session {
		return nil, retentionProtocol()
	}
	observation, err := parseRetentionCatchUpObservation(m["observation"])
	if err != nil {
		return nil, err
	}
	if request != nil && (observation.Generation != request.Generation || observation.ExaminedCandidates > request.Limits.MaximumCandidates ||
		observation.LogicalIOBytes > request.Limits.MaximumLogicalIOBytes || observation.DeviceReadBytes > request.Limits.MaximumDeviceIOBytes ||
		observation.DeviceMetadataOperations > request.Limits.MaximumMetadataOperations) {
		return nil, retentionProtocol()
	}
	return &RetentionCatchUpSessionResponse{Session: token, Observation: *observation}, nil
}
