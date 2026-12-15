package cogniviumdb

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
)

func validRetentionState(state string) bool {
	switch RetentionLifecycleState(state) {
	case RetentionBuilding, RetentionReady, RetentionActive, RetentionRetired, RetentionReclaimed, RetentionFailed:
		return true
	default:
		return false
	}
}
func retentionObject(value any, uints, nullable, booleans, other []string) (map[string]any, error) {
	item, ok := value.(map[string]any)
	if !ok || len(item) != len(uints)+len(nullable)+len(booleans)+len(other) {
		return nil, retentionProtocol()
	}
	for _, fields := range [][]string{uints, nullable, booleans, other} {
		for _, name := range fields {
			if _, exists := item[name]; !exists {
				return nil, retentionProtocol()
			}
		}
	}
	for _, name := range uints {
		if _, ok := item[name].(uint64); !ok {
			return nil, retentionProtocol()
		}
	}
	for _, name := range nullable {
		if item[name] != nil {
			if _, ok := item[name].(uint64); !ok {
				return nil, retentionProtocol()
			}
		}
	}
	for _, name := range booleans {
		if _, ok := item[name].(bool); !ok {
			return nil, retentionProtocol()
		}
	}
	return item, nil
}
func nullableRetention(item map[string]any, name string) *uint64 {
	if item[name] == nil {
		return nil
	}
	value := item[name].(uint64)
	return &value
}
func retentionToken(value any) (map[string]any, error) {
	item, err := retentionObject(value, []string{"version", "revision", "after_generation"}, nil, nil,
		[]string{"state", "catalog_epoch", "authentication"})
	if err != nil {
		return nil, err
	}
	if item["version"].(uint64) != 1 || item["after_generation"].(uint64) == 0 {
		return nil, retentionProtocol()
	}
	if item["state"] != nil {
		state, ok := item["state"].(string)
		if !ok || !validRetentionState(state) {
			return nil, retentionProtocol()
		}
	}
	for name, size := range map[string]int{"catalog_epoch": 16, "authentication": 32} {
		array, ok := item[name].([]any)
		if !ok || len(array) != size {
			return nil, retentionProtocol()
		}
		for _, byte := range array {
			n, ok := byte.(uint64)
			if !ok || n > 255 {
				return nil, retentionProtocol()
			}
		}
	}
	encoded, err := json.Marshal(item)
	if err != nil || len(encoded) > 512 {
		return nil, retentionProtocol()
	}
	return item, nil
}
func previousRetention(request RetentionGenerationsRequest) (map[string]any, error) {
	if request.Continuation == "" {
		return nil, nil
	}
	if len(request.Continuation) > 512 {
		return nil, invalidRequest("retention continuation length")
	}
	value, err := decodeExactJSON([]byte(request.Continuation))
	if err != nil {
		return nil, invalidRequest("retention continuation shape")
	}
	token, err := retentionToken(value)
	if err != nil || !retentionFilter(token["state"], request.State) {
		return nil, invalidRequest("retention continuation shape/filter")
	}
	return token, nil
}
func retentionFilter(value any, expected RetentionLifecycleState) bool {
	if expected == "" {
		return value == nil
	}
	return value == string(expected)
}
func RetentionGenerationsEndpoint(request RetentionGenerationsRequest) (Endpoint, error) {
	if request.Limit < 1 || request.Limit > 256 || request.MaximumExamined < 1 || request.MaximumExamined > 4096 ||
		request.MaximumOutputBytes < 2048 || request.MaximumOutputBytes > 131072 || request.DeadlineMs < 1 || request.DeadlineMs > 30000 ||
		(request.State != "" && !validRetentionState(string(request.State))) {
		return Endpoint{}, invalidRequest("retention request bound")
	}
	if _, err := previousRetention(request); err != nil {
		return Endpoint{}, err
	}
	query := fmt.Sprintf("limit=%d&maximum_examined=%d&maximum_output_bytes=%d&deadline_ms=%d", request.Limit, request.MaximumExamined, request.MaximumOutputBytes, request.DeadlineMs)
	if request.State != "" {
		query += "&state=" + string(request.State)
	}
	if request.Continuation != "" {
		encoded, err := encodeComponent(request.Continuation, 512, "continuation")
		if err != nil {
			return Endpoint{}, invalidRequest("retention continuation encoding")
		}
		query += "&continuation=" + encoded
	}
	return retentionEndpoint("/v1/retention/generations", query, int64(request.MaximumOutputBytes))
}
func retentionEndpoint(path, query string, cap int64) (Endpoint, error) {
	if len(query) > 4096 {
		return Endpoint{}, invalidRequest("retention query bound")
	}
	endpoint := fixed("GET", path+"?"+query, false, bodyForbidden)
	endpoint.maxResponseBytes = cap
	return endpoint, nil
}
func RetentionHealthEndpoint(request RetentionReadRequest) (Endpoint, error) {
	if request.DeadlineMs < 1 || request.DeadlineMs > 30000 {
		return Endpoint{}, invalidRequest("retention deadline bound")
	}
	return retentionEndpoint("/v1/retention/health", fmt.Sprintf("deadline_ms=%d", request.DeadlineMs), 2048)
}
func RetentionGenerationEndpoint(generation uint64, request RetentionReadRequest) (Endpoint, error) {
	if generation == 0 {
		return Endpoint{}, invalidRequest("generation must be nonzero")
	}
	if _, err := RetentionHealthEndpoint(request); err != nil {
		return Endpoint{}, err
	}
	return retentionEndpoint(fmt.Sprintf("/v1/retention/generations/%d", generation), fmt.Sprintf("deadline_ms=%d", request.DeadlineMs), 2048)
}
func parseRetentionMetadata(value any) (RetentionGenerationMetadata, error) {
	m, err := retentionObject(value, []string{"generation", "target_seq", "base_seq", "delta_seq"},
		[]string{"artifact_bytes", "activated_at", "retired_at", "reclaimed_at"}, []string{"has_failure"}, []string{"state"})
	if err != nil {
		return RetentionGenerationMetadata{}, err
	}
	state, ok := m["state"].(string)
	if !ok || !validRetentionState(state) || m["generation"].(uint64) == 0 {
		return RetentionGenerationMetadata{}, retentionProtocol()
	}
	return RetentionGenerationMetadata{Generation: m["generation"].(uint64), State: RetentionLifecycleState(state), TargetSeq: m["target_seq"].(uint64),
		BaseSeq: m["base_seq"].(uint64), DeltaSeq: m["delta_seq"].(uint64), ArtifactBytes: nullableRetention(m, "artifact_bytes"), ActivatedAt: nullableRetention(m, "activated_at"),
		RetiredAt: nullableRetention(m, "retired_at"), ReclaimedAt: nullableRetention(m, "reclaimed_at"), HasFailure: m["has_failure"].(bool)}, nil
}
func parseRetentionHealth(value any) (*RetentionHealthResponse, error) {
	m, err := retentionObject(value, []string{"catalog_revision", "total_generations", "building", "ready", "active", "retired", "reclaimed", "failed", "provider_config_bytes", "referenced_artifact_bytes"},
		[]string{"catalog_active_generation", "runtime_generation", "runtime_durable_head"}, []string{"runtime_has_error"}, []string{"runtime_phase"})
	if err != nil {
		return nil, err
	}
	phase, ok := m["runtime_phase"].(string)
	if !ok || (phase != "unavailable" && phase != "opening" && phase != "active" && phase != "fenced") {
		return nil, retentionProtocol()
	}
	return &RetentionHealthResponse{CatalogRevision: m["catalog_revision"].(uint64), TotalGenerations: m["total_generations"].(uint64),
		Building: m["building"].(uint64), Ready: m["ready"].(uint64), Active: m["active"].(uint64), Retired: m["retired"].(uint64), Reclaimed: m["reclaimed"].(uint64), Failed: m["failed"].(uint64),
		ProviderConfigBytes: m["provider_config_bytes"].(uint64), ReferencedArtifactBytes: m["referenced_artifact_bytes"].(uint64),
		CatalogActiveGeneration: nullableRetention(m, "catalog_active_generation"), RuntimePhase: RetentionRuntimePhase(phase),
		RuntimeGeneration: nullableRetention(m, "runtime_generation"), RuntimeDurableHead: nullableRetention(m, "runtime_durable_head"), RuntimeHasError: m["runtime_has_error"].(bool)}, nil
}
func parseRetentionPage(value any, request RetentionGenerationsRequest) (*RetentionGenerationsResponse, error) {
	m, err := retentionObject(value, []string{"revision", "examined"}, nil, nil, []string{"rows", "continuation"})
	if err != nil {
		return nil, err
	}
	rows, ok := m["rows"].([]any)
	examined := m["examined"].(uint64)
	if !ok || len(rows) > request.Limit || examined < uint64(len(rows)) || examined > uint64(request.MaximumExamined) {
		return nil, retentionProtocol()
	}
	old, err := previousRetention(request)
	if err != nil {
		return nil, err
	}
	start := uint64(0)
	if old != nil {
		start = old["after_generation"].(uint64)
		if old["revision"] != m["revision"] {
			return nil, retentionProtocol()
		}
	}
	after := start
	output := &RetentionGenerationsResponse{Rows: make([]RetentionGenerationMetadata, 0, len(rows)), Revision: m["revision"].(uint64), Examined: int(examined)}
	for _, row := range rows {
		metadata, err := parseRetentionMetadata(row)
		if err != nil {
			return nil, err
		}
		if metadata.Generation <= after || (request.State != "" && metadata.State != request.State) {
			return nil, retentionProtocol()
		}
		after = metadata.Generation
		output.Rows = append(output.Rows, metadata)
	}
	if m["continuation"] != nil {
		next, err := retentionToken(m["continuation"])
		if err != nil {
			return nil, err
		}
		if examined == 0 || next["revision"] != m["revision"] || !retentionFilter(next["state"], request.State) || next["after_generation"].(uint64) < after || next["after_generation"].(uint64) <= start {
			return nil, retentionProtocol()
		}
		if old != nil && !reflect.DeepEqual(old["catalog_epoch"], next["catalog_epoch"]) {
			return nil, retentionProtocol()
		}
		encoded, err := json.Marshal(next)
		if err != nil {
			return nil, retentionProtocol()
		}
		text := string(encoded)
		output.Continuation = &text
	}
	return output, nil
}
func (client *Client) retentionRead(ctx context.Context, endpoint Endpoint, options RequestOptions) (any, error) {
	response, err := client.Do(ctx, endpoint, nil, options)
	if err != nil {
		return nil, err
	}
	return decodeExactJSON(response.Body)
}
func (client *Client) RetentionGenerations(ctx context.Context, request *RetentionGenerationsRequest) (*RetentionGenerationsResponse, error) {
	return client.RetentionGenerationsWithOptions(ctx, request, RequestOptions{})
}
func (client *Client) RetentionGenerationsWithOptions(ctx context.Context, request *RetentionGenerationsRequest, options RequestOptions) (*RetentionGenerationsResponse, error) {
	snapshot := DefaultRetentionGenerationsRequest()
	if request != nil {
		snapshot = *request
	}
	endpoint, err := RetentionGenerationsEndpoint(snapshot)
	if err != nil {
		return nil, err
	}
	value, err := client.retentionRead(ctx, endpoint, options)
	if err != nil {
		return nil, err
	}
	return parseRetentionPage(value, snapshot)
}
func (client *Client) RetentionGeneration(ctx context.Context, generation uint64, request *RetentionReadRequest) (*RetentionGenerationMetadata, error) {
	return client.RetentionGenerationWithOptions(ctx, generation, request, RequestOptions{})
}
func (client *Client) RetentionGenerationWithOptions(ctx context.Context, generation uint64, request *RetentionReadRequest, options RequestOptions) (*RetentionGenerationMetadata, error) {
	snapshot := DefaultRetentionReadRequest()
	if request != nil {
		snapshot = *request
	}
	endpoint, err := RetentionGenerationEndpoint(generation, snapshot)
	if err != nil {
		return nil, err
	}
	value, err := client.retentionRead(ctx, endpoint, options)
	if err != nil {
		return nil, err
	}
	metadata, err := parseRetentionMetadata(value)
	if err != nil {
		return nil, err
	}
	if metadata.Generation != generation {
		return nil, retentionProtocol()
	}
	return &metadata, nil
}
func (client *Client) RetentionHealth(ctx context.Context, request *RetentionReadRequest) (*RetentionHealthResponse, error) {
	return client.RetentionHealthWithOptions(ctx, request, RequestOptions{})
}
func (client *Client) RetentionHealthWithOptions(ctx context.Context, request *RetentionReadRequest, options RequestOptions) (*RetentionHealthResponse, error) {
	snapshot := DefaultRetentionReadRequest()
	if request != nil {
		snapshot = *request
	}
	endpoint, err := RetentionHealthEndpoint(snapshot)
	if err != nil {
		return nil, err
	}
	value, err := client.retentionRead(ctx, endpoint, options)
	if err != nil {
		return nil, err
	}
	return parseRetentionHealth(value)
}
