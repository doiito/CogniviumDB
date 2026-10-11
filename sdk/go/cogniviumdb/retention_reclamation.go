package cogniviumdb

import (
	"context"
	"encoding/json"
)

func retentionReclamationEndpoint(path string, cap int64, keyed bool) Endpoint {
	endpoint := fixed("POST", "/v1/retention/"+path, keyed, bodyRequired)
	endpoint.maxResponseBytes = cap
	return endpoint
}
func RetentionReclaimEndpoint() Endpoint { return retentionReclamationEndpoint("reclaim", 8192, true) }
func RetentionDiscardFailedEndpoint() Endpoint {
	return retentionReclamationEndpoint("discard-failed", 8192, true)
}
func RetentionReclamationPlanEndpoint(request *RetentionReclamationPlanRequest) (Endpoint, error) {
	snapshot, _, err := retentionPlanSnapshot(request)
	if err != nil {
		return Endpoint{}, err
	}
	return retentionReclamationEndpoint("reclamation-plan", int64(snapshot.MaximumOutputBytes), false), nil
}

func cloneRetentionSet(generations []uint64, revision uint64) ([]uint64, error) {
	if len(generations) < 1 || len(generations) > 256 || revision == 0 {
		return nil, invalidRequest("bounded terminal set and nonzero CAS required")
	}
	previous := uint64(0)
	for _, value := range generations {
		if value <= previous {
			return nil, invalidRequest("terminal set must be nonzero and strictly ascending")
		}
		previous = value
	}
	return append([]uint64(nil), generations...), nil
}
func reclaimSnapshot(request *RetentionReclaimRequest) (RetentionReclaimRequest, error) {
	if request == nil {
		return RetentionReclaimRequest{}, invalidRequest("explicit terminal request required")
	}
	snapshot := *request
	if snapshot.MinimumRetiredCommits == 0 || snapshot.Limits.validate() != nil {
		return RetentionReclaimRequest{}, invalidRequest("invalid terminal grace or limits")
	}
	var err error
	snapshot.Generations, err = cloneRetentionSet(snapshot.Generations, snapshot.ExpectedCatalogRevision)
	return snapshot, err
}
func discardSnapshot(request *RetentionDiscardFailedRequest) (RetentionDiscardFailedRequest, error) {
	if request == nil {
		return RetentionDiscardFailedRequest{}, invalidRequest("explicit terminal request required")
	}
	snapshot := *request
	if snapshot.Limits.validate() != nil {
		return RetentionDiscardFailedRequest{}, invalidRequest("invalid terminal limits")
	}
	var err error
	snapshot.Generations, err = cloneRetentionSet(snapshot.Generations, snapshot.ExpectedCatalogRevision)
	return snapshot, err
}
func (client *Client) PlanRetentionReclamation(ctx context.Context, request *RetentionReclamationPlanRequest) (*RetentionReclamationPlanResponse, error) {
	return client.PlanRetentionReclamationWithOptions(ctx, request, RequestOptions{})
}
func (client *Client) PlanRetentionReclamationWithOptions(ctx context.Context, request *RetentionReclamationPlanRequest, options RequestOptions) (*RetentionReclamationPlanResponse, error) {
	snapshot, old, err := retentionPlanSnapshot(request)
	if err != nil {
		return nil, err
	}
	type wire RetentionReclamationPlanRequest
	body, err := json.Marshal(wire(snapshot))
	if err != nil {
		return nil, err
	}
	response, err := client.doEncoded(ctx, retentionReclamationEndpoint("reclamation-plan", int64(snapshot.MaximumOutputBytes), false), body, options)
	if err != nil {
		return nil, err
	}
	return parseRetentionPlan(response.Body, snapshot, old)
}
func (client *Client) ReclaimRetentionGenerations(ctx context.Context, key string, request *RetentionReclaimRequest) (*RetentionTerminalHTTPResponse, error) {
	return client.ReclaimRetentionGenerationsWithOptions(ctx, request, RequestOptions{IdempotencyKey: key})
}
func (client *Client) ReclaimRetentionGenerationsWithOptions(ctx context.Context, request *RetentionReclaimRequest, options RequestOptions) (*RetentionTerminalHTTPResponse, error) {
	snapshot, err := reclaimSnapshot(request)
	if err != nil {
		return nil, err
	}
	type wire RetentionReclaimRequest
	body, err := json.Marshal(wire(snapshot))
	if err != nil {
		return nil, err
	}
	return client.retentionTerminal(ctx, RetentionReclaimEndpoint(), body, options, RetentionReclaimRetired, snapshot.Generations)
}
func (client *Client) DiscardFailedRetentionGenerations(ctx context.Context, key string, request *RetentionDiscardFailedRequest) (*RetentionTerminalHTTPResponse, error) {
	return client.DiscardFailedRetentionGenerationsWithOptions(ctx, request, RequestOptions{IdempotencyKey: key})
}
func (client *Client) DiscardFailedRetentionGenerationsWithOptions(ctx context.Context, request *RetentionDiscardFailedRequest, options RequestOptions) (*RetentionTerminalHTTPResponse, error) {
	snapshot, err := discardSnapshot(request)
	if err != nil {
		return nil, err
	}
	type wire RetentionDiscardFailedRequest
	body, err := json.Marshal(wire(snapshot))
	if err != nil {
		return nil, err
	}
	return client.retentionTerminal(ctx, RetentionDiscardFailedEndpoint(), body, options, RetentionDiscardFailed, snapshot.Generations)
}
func (client *Client) retentionTerminal(ctx context.Context, endpoint Endpoint, body []byte, options RequestOptions, operation RetentionTerminalKind, generations []uint64) (*RetentionTerminalHTTPResponse, error) {
	if err := validateRetentionWriteOptions(options); err != nil {
		return nil, err
	}
	response, err := client.doEncoded(ctx, endpoint, body, options)
	if err != nil {
		return nil, err
	}
	return parseRetentionTerminal(response.Body, operation, generations)
}
