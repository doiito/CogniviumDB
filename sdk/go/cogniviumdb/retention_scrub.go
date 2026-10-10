package cogniviumdb

import (
	"context"
	"encoding/json"
	"fmt"
)

func RetentionScrubEndpoint(generation uint64) (Endpoint, error) {
	if generation == 0 {
		return Endpoint{}, invalidRequest("generation must be nonzero")
	}
	endpoint := fixed("POST", fmt.Sprintf("/v1/retention/generations/%d/scrub", generation), false, bodyRequired)
	endpoint.maxResponseBytes = 4096
	return endpoint, nil
}

func parseRetentionScrub(body []byte, generation uint64, limits RetentionInspectionLimits) (*RetentionScrubResponse, error) {
	if len(body) > 2048 {
		return nil, retentionProtocol()
	}
	value, err := decodeExactJSON(body)
	if err != nil {
		return nil, err
	}
	m, err := retentionObject(value, []string{"generation", "base_seq", "catalog_revision", "checked_artifacts", "checked_dependencies",
		"checked_pages", "checked_bytes", "examined_candidates", "logical_io_bytes", "device_read_bytes", "device_write_bytes",
		"device_metadata_operations"}, nil, []string{"full_artifact"}, []string{"state", "scope"})
	if err != nil {
		return nil, err
	}
	state, ok := m["state"].(string)
	if !ok || state != "ready" && state != "active" && state != "retired" || m["scope"] != "base_artifact" ||
		m["generation"].(uint64) != generation || !m["full_artifact"].(bool) || m["checked_artifacts"].(uint64) == 0 ||
		m["device_write_bytes"].(uint64) != 0 || m["examined_candidates"].(uint64) > limits.MaximumCandidates ||
		m["logical_io_bytes"].(uint64) > limits.MaximumLogicalIOBytes || m["device_read_bytes"].(uint64) > limits.MaximumDeviceIOBytes ||
		m["device_metadata_operations"].(uint64) > limits.MaximumMetadataOperations {
		return nil, retentionProtocol()
	}
	return &RetentionScrubResponse{Generation: generation, State: RetentionLifecycleState(state), Scope: "base_artifact", FullArtifact: true,
		BaseSeq: m["base_seq"].(uint64), CatalogRevision: m["catalog_revision"].(uint64), CheckedArtifacts: m["checked_artifacts"].(uint64),
		CheckedDependencies: m["checked_dependencies"].(uint64), CheckedPages: m["checked_pages"].(uint64), CheckedBytes: m["checked_bytes"].(uint64),
		ExaminedCandidates: m["examined_candidates"].(uint64), LogicalIOBytes: m["logical_io_bytes"].(uint64), DeviceReadBytes: m["device_read_bytes"].(uint64),
		DeviceWriteBytes: 0, DeviceMetadataOperations: m["device_metadata_operations"].(uint64)}, nil
}

// ScrubRetentionGeneration performs one fresh bounded check, never a cached proof.
func (client *Client) ScrubRetentionGeneration(ctx context.Context, generation uint64, request *RetentionScrubRequest) (*RetentionScrubResponse, error) {
	return client.ScrubRetentionGenerationWithOptions(ctx, generation, request, RequestOptions{})
}
func (client *Client) ScrubRetentionGenerationWithOptions(ctx context.Context, generation uint64, request *RetentionScrubRequest, options RequestOptions) (*RetentionScrubResponse, error) {
	endpoint, err := RetentionScrubEndpoint(generation)
	if err != nil {
		return nil, err
	}
	snapshot := DefaultRetentionScrubRequest()
	if request != nil {
		snapshot = *request
	}
	body, err := json.Marshal(snapshot)
	if err != nil {
		return nil, err
	}
	response, err := client.doEncoded(ctx, endpoint, body, options)
	if err != nil {
		return nil, err
	}
	return parseRetentionScrub(response.Body, generation, snapshot.Limits)
}
