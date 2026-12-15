package cogniviumdb

import "encoding/json"

func (request RetentionReclaimRequest) MarshalJSON() ([]byte, error) {
	snapshot, err := reclaimSnapshot(&request)
	if err != nil {
		return nil, err
	}
	type wire RetentionReclaimRequest
	return json.Marshal(wire(snapshot))
}
func (request RetentionDiscardFailedRequest) MarshalJSON() ([]byte, error) {
	snapshot, err := discardSnapshot(&request)
	if err != nil {
		return nil, err
	}
	type wire RetentionDiscardFailedRequest
	return json.Marshal(wire(snapshot))
}
func decodeRetentionTerminalRequest(body []byte, reclaim bool) ([]uint64, uint64, uint64, RetentionInspectionLimits, error) {
	invalid := func() ([]uint64, uint64, uint64, RetentionInspectionLimits, error) {
		return nil, 0, 0, RetentionInspectionLimits{}, invalidRequest("invalid complete persisted terminal request")
	}
	if len(body) > 8192 {
		return invalid()
	}
	value, err := decodeExactJSON(body)
	if err != nil {
		return invalid()
	}
	uints := []string{"expected_catalog_revision"}
	if reclaim {
		uints = append(uints, "minimum_retired_commits")
	}
	m, err := retentionObject(value, uints, nil, nil, []string{"generations", "limits"})
	if err != nil {
		return invalid()
	}
	raw, ok := m["generations"].([]any)
	if !ok || len(raw) < 1 || len(raw) > 256 {
		return invalid()
	}
	generations := make([]uint64, len(raw))
	for i, value := range raw {
		var ok bool
		generations[i], ok = value.(uint64)
		if !ok {
			return invalid()
		}
	}
	revision := m["expected_catalog_revision"].(uint64)
	if _, err := cloneRetentionSet(generations, revision); err != nil {
		return invalid()
	}
	limits, err := parseRetentionInspectionLimits(m["limits"])
	if err != nil {
		return invalid()
	}
	grace := uint64(1)
	if reclaim {
		grace = m["minimum_retired_commits"].(uint64)
		if grace == 0 {
			return invalid()
		}
	}
	return generations, revision, grace, limits, nil
}

// Atomic decode: no failed parse can change the original replay parameters.
func (request *RetentionReclaimRequest) UnmarshalJSON(body []byte) error {
	if request == nil {
		return invalidRequest("nil persisted terminal receiver")
	}
	set, revision, grace, limits, err := decodeRetentionTerminalRequest(body, true)
	if err != nil {
		return err
	}
	*request = RetentionReclaimRequest{Generations: set, ExpectedCatalogRevision: revision, MinimumRetiredCommits: grace, Limits: limits}
	return nil
}
func (request *RetentionDiscardFailedRequest) UnmarshalJSON(body []byte) error {
	if request == nil {
		return invalidRequest("nil persisted terminal receiver")
	}
	set, revision, _, limits, err := decodeRetentionTerminalRequest(body, false)
	if err != nil {
		return err
	}
	*request = RetentionDiscardFailedRequest{Generations: set, ExpectedCatalogRevision: revision, Limits: limits}
	return nil
}
func (request RetentionReclamationPlanRequest) MarshalJSON() ([]byte, error) {
	snapshot, _, err := retentionPlanSnapshot(&request)
	if err != nil {
		return nil, err
	}
	type wire RetentionReclamationPlanRequest
	return json.Marshal(wire(snapshot))
}
