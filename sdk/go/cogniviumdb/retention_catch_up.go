package cogniviumdb

import (
	"context"
	"encoding/json"
)

func RetentionCatchUpEndpoint() Endpoint         { return retentionCatchUpEndpoint("", false) }
func RetentionCatchUpStatusEndpoint() Endpoint   { return retentionCatchUpEndpoint("/status", false) }
func RetentionCatchUpAdvanceEndpoint() Endpoint  { return retentionCatchUpEndpoint("/advance", false) }
func RetentionCatchUpActivateEndpoint() Endpoint { return retentionCatchUpEndpoint("/activate", true) }
func RetentionCatchUpRollbackEndpoint() Endpoint { return retentionCatchUpEndpoint("/rollback", true) }
func RetentionCatchUpRefreshEndpoint() Endpoint  { return retentionCatchUpEndpoint("/refresh", false) }
func RetentionCatchUpCancelEndpoint() Endpoint   { return retentionCatchUpEndpoint("/cancel", false) }
func retentionCatchUpEndpoint(suffix string, keyed bool) Endpoint {
	endpoint := fixed("POST", "/v1/retention/catch-up"+suffix, keyed, bodyRequired)
	endpoint.maxResponseBytes = 4096
	return endpoint
}
func (client *Client) CatchUpRetentionGeneration(ctx context.Context, request *RetentionCatchUpRequest) (*RetentionCatchUpSessionResponse, error) {
	return client.CatchUpRetentionGenerationWithOptions(ctx, request, RequestOptions{})
}
func (client *Client) CatchUpRetentionGenerationWithOptions(ctx context.Context, request *RetentionCatchUpRequest, options RequestOptions) (*RetentionCatchUpSessionResponse, error) {
	if request == nil {
		return nil, invalidRequest("catch-up prepare required")
	}
	snapshot := *request
	body, err := json.Marshal(snapshot)
	if err != nil {
		return nil, err
	}
	response, err := client.doEncoded(ctx, RetentionCatchUpEndpoint(), body, options)
	if err != nil {
		return nil, err
	}
	return parseRetentionCatchUpSession(response.Body, "", &snapshot)
}
func (client *Client) RetentionCatchUpStatus(ctx context.Context, request *RetentionCatchUpSessionRequest) (*RetentionCatchUpSessionResponse, error) {
	return client.RetentionCatchUpStatusWithOptions(ctx, request, RequestOptions{})
}
func (client *Client) RetentionCatchUpStatusWithOptions(ctx context.Context, request *RetentionCatchUpSessionRequest, options RequestOptions) (*RetentionCatchUpSessionResponse, error) {
	return client.catchUpObserve(ctx, request, options, RetentionCatchUpStatusEndpoint())
}
func (client *Client) AdvanceRetentionCatchUpSession(ctx context.Context, request *RetentionCatchUpSessionRequest) (*RetentionCatchUpSessionResponse, error) {
	return client.AdvanceRetentionCatchUpSessionWithOptions(ctx, request, RequestOptions{})
}
func (client *Client) AdvanceRetentionCatchUpSessionWithOptions(ctx context.Context, request *RetentionCatchUpSessionRequest, options RequestOptions) (*RetentionCatchUpSessionResponse, error) {
	return client.catchUpObserve(ctx, request, options, RetentionCatchUpAdvanceEndpoint())
}
func (client *Client) catchUpObserve(ctx context.Context, request *RetentionCatchUpSessionRequest, options RequestOptions, endpoint Endpoint) (*RetentionCatchUpSessionResponse, error) {
	if request == nil {
		return nil, invalidRequest("catch-up session required")
	}
	snapshot := *request
	body, err := json.Marshal(snapshot)
	if err != nil {
		return nil, err
	}
	response, err := client.doEncoded(ctx, endpoint, body, options)
	if err != nil {
		return nil, err
	}
	return parseRetentionCatchUpSession(response.Body, snapshot.Session, nil)
}
func (client *Client) ActivateRetentionCatchUpSession(ctx context.Context, key string, request *RetentionCatchUpSessionSwitchRequest) (*RetentionWriteResponse, error) {
	return client.ActivateRetentionCatchUpSessionWithOptions(ctx, request, RequestOptions{IdempotencyKey: key})
}
func (client *Client) ActivateRetentionCatchUpSessionWithOptions(ctx context.Context, request *RetentionCatchUpSessionSwitchRequest, options RequestOptions) (*RetentionWriteResponse, error) {
	return client.catchUpSwitch(ctx, request, options, false)
}
func (client *Client) RollbackRetentionCatchUpSession(ctx context.Context, key string, request *RetentionCatchUpSessionSwitchRequest) (*RetentionWriteResponse, error) {
	return client.RollbackRetentionCatchUpSessionWithOptions(ctx, request, RequestOptions{IdempotencyKey: key})
}
func (client *Client) RollbackRetentionCatchUpSessionWithOptions(ctx context.Context, request *RetentionCatchUpSessionSwitchRequest, options RequestOptions) (*RetentionWriteResponse, error) {
	return client.catchUpSwitch(ctx, request, options, true)
}
func (client *Client) catchUpSwitch(ctx context.Context, request *RetentionCatchUpSessionSwitchRequest, options RequestOptions, rollback bool) (*RetentionWriteResponse, error) {
	if request == nil {
		return nil, invalidRequest("explicit catch-up switch required")
	}
	snapshot := *request
	if rollback && snapshot.expectedActive == nil {
		return nil, invalidRequest("rollback requires nonnull CAS")
	}
	body, err := json.Marshal(snapshot)
	if err != nil {
		return nil, err
	}
	endpoint := RetentionCatchUpActivateEndpoint()
	if rollback {
		endpoint = RetentionCatchUpRollbackEndpoint()
	}
	response, err := client.retentionWrite(ctx, endpoint, body, options, RetentionActive, 0)
	if err != nil {
		return nil, err
	}
	if snapshot.expectedActive != nil && response.Generation == *snapshot.expectedActive {
		return nil, retentionProtocol()
	}
	return response, nil
}
func (client *Client) RefreshRetentionCatchUpSession(ctx context.Context, request *RetentionCatchUpSessionRequest) (*RetentionCatchUpResponse, error) {
	return client.RefreshRetentionCatchUpSessionWithOptions(ctx, request, RequestOptions{})
}
func (client *Client) RefreshRetentionCatchUpSessionWithOptions(ctx context.Context, request *RetentionCatchUpSessionRequest, options RequestOptions) (*RetentionCatchUpResponse, error) {
	response, err := client.catchUpSession(ctx, request, options, RetentionCatchUpRefreshEndpoint())
	if err != nil {
		return nil, err
	}
	value, err := catchUpExact(response.Body)
	if err != nil {
		return nil, err
	}
	proof, err := parseRetentionCatchUpObservation(value)
	if err != nil {
		return nil, err
	}
	if proof.State != RetentionActive {
		return nil, retentionProtocol()
	}
	return proof, nil
}
func (client *Client) CancelRetentionCatchUpSession(ctx context.Context, request *RetentionCatchUpSessionRequest) (*RetentionCatchUpCancelled, error) {
	return client.CancelRetentionCatchUpSessionWithOptions(ctx, request, RequestOptions{})
}
func (client *Client) CancelRetentionCatchUpSessionWithOptions(ctx context.Context, request *RetentionCatchUpSessionRequest, options RequestOptions) (*RetentionCatchUpCancelled, error) {
	response, err := client.catchUpSession(ctx, request, options, RetentionCatchUpCancelEndpoint())
	if err != nil {
		return nil, err
	}
	value, err := catchUpExact(response.Body)
	if err != nil {
		return nil, err
	}
	m, err := retentionObject(value, nil, nil, []string{"released"}, nil)
	if err != nil {
		return nil, err
	}
	if !m["released"].(bool) {
		return nil, retentionProtocol()
	}
	return &RetentionCatchUpCancelled{Released: true}, nil
}
func (client *Client) catchUpSession(ctx context.Context, request *RetentionCatchUpSessionRequest, options RequestOptions, endpoint Endpoint) (*Response, error) {
	if request == nil {
		return nil, invalidRequest("catch-up session required")
	}
	body, err := json.Marshal(*request)
	if err != nil {
		return nil, err
	}
	return client.doEncoded(ctx, endpoint, body, options)
}
