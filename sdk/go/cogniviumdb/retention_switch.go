package cogniviumdb

import (
	"context"
	"encoding/json"
)

func RetentionActivateEndpoint(generation uint64) (Endpoint, error) {
	return retentionSwitchEndpoint(generation, false)
}
func RetentionRollbackEndpoint(generation uint64) (Endpoint, error) {
	return retentionSwitchEndpoint(generation, true)
}
func retentionSwitchEndpoint(generation uint64, rollback bool) (Endpoint, error) {
	if generation == 0 {
		return Endpoint{}, invalidRequest("generation must be nonzero")
	}
	operation := "activate"
	if rollback {
		operation = "rollback"
	}
	return retentionWriteEndpoint(operation, generation), nil
}
func switchRetentionCommand(generation uint64, request *RetentionSwitchRequest, rollback bool) ([]byte, error) {
	if request == nil || !request.explicitCAS || generation == 0 {
		return nil, invalidRequest("explicit NewRetentionSwitchRequest required")
	}
	snapshot := *request
	expected := snapshot.ExpectedActive()
	if expected == nil && rollback || expected != nil && (*expected == 0 || *expected == generation) {
		return nil, invalidRequest("invalid retention switch CAS")
	}
	limits := snapshot.Limits
	if limits.DeadlineMs < 1 || limits.DeadlineMs > 604800000 || limits.MaximumTailCommits < 1 || limits.MaximumTailCommits > 64 ||
		limits.MaximumCandidates == 0 || limits.MaximumLogicalIOBytes == 0 || limits.MaximumDeviceIOBytes == 0 || limits.MaximumMetadataOperations == 0 {
		return nil, invalidRequest("invalid retention switch limits")
	}
	return json.Marshal(struct {
		ExpectedActive *uint64               `json:"expected_active"`
		Limits         RetentionSwitchLimits `json:"limits"`
	}{expected, limits})
}
func (client *Client) ActivateRetentionGeneration(ctx context.Context, generation uint64, key string, request *RetentionSwitchRequest) (*RetentionWriteResponse, error) {
	return client.ActivateRetentionGenerationWithOptions(ctx, generation, request, RequestOptions{IdempotencyKey: key})
}
func (client *Client) ActivateRetentionGenerationWithOptions(ctx context.Context, generation uint64, request *RetentionSwitchRequest, options RequestOptions) (*RetentionWriteResponse, error) {
	return client.switchRetentionGeneration(ctx, generation, request, options, false)
}
func (client *Client) RollbackRetentionGeneration(ctx context.Context, generation uint64, key string, request *RetentionSwitchRequest) (*RetentionWriteResponse, error) {
	return client.RollbackRetentionGenerationWithOptions(ctx, generation, request, RequestOptions{IdempotencyKey: key})
}
func (client *Client) RollbackRetentionGenerationWithOptions(ctx context.Context, generation uint64, request *RetentionSwitchRequest, options RequestOptions) (*RetentionWriteResponse, error) {
	return client.switchRetentionGeneration(ctx, generation, request, options, true)
}
func (client *Client) switchRetentionGeneration(ctx context.Context, generation uint64, request *RetentionSwitchRequest, options RequestOptions, rollback bool) (*RetentionWriteResponse, error) {
	endpoint, err := retentionSwitchEndpoint(generation, rollback)
	if err != nil {
		return nil, err
	}
	body, err := switchRetentionCommand(generation, request, rollback)
	if err != nil {
		return nil, err
	}
	return client.retentionWrite(ctx, endpoint, body, options, RetentionActive, generation)
}
