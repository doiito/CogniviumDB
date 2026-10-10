package cogniviumdb

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

func RetentionRegisterEndpoint() Endpoint { return retentionWriteEndpoint("register", 0) }
func RetentionBuildEndpoint(generation uint64) (Endpoint, error) {
	if generation == 0 {
		return Endpoint{}, invalidRequest("generation must be nonzero")
	}
	return retentionWriteEndpoint("build", generation), nil
}
func RetentionFailEndpoint(generation uint64) (Endpoint, error) {
	if generation == 0 {
		return Endpoint{}, invalidRequest("generation must be nonzero")
	}
	return retentionWriteEndpoint("fail", generation), nil
}
func retentionWriteEndpoint(operation string, generation uint64) Endpoint {
	path := "/v1/retention/generations"
	if generation != 0 {
		path += fmt.Sprintf("/%d/%s", generation, operation)
	}
	endpoint := fixed("POST", path, true, bodyRequired)
	endpoint.maxResponseBytes = 4096
	return endpoint
}
func retentionASCII(value string, maximum int, allowed func(byte) bool) bool {
	if len(value) < 1 || len(value) > maximum {
		return false
	}
	for index := 0; index < len(value); index++ {
		if !allowed(value[index]) {
			return false
		}
	}
	return true
}
func providerByte(value byte) bool {
	return value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || strings.ContainsRune("_.-", rune(value))
}
func rawRetentionOptions(raw string) error {
	if len(raw) < 1 || len(raw) > 65536 || !utf8.ValidString(raw) {
		return invalidRequest("invalid bounded provider options")
	}
	depth, quoted, escaped := 0, false, false
	for _, value := range raw {
		if quoted {
			if escaped {
				escaped = false
			} else if value == '\\' {
				escaped = true
			} else if value == '"' {
				quoted = false
			}
		} else if value == '"' {
			quoted = true
		} else if value == '[' || value == '{' {
			depth++
			if depth > 128 {
				return invalidRequest("provider options depth")
			}
		} else if value == ']' || value == '}' {
			depth--
		}
	}
	trimmed := strings.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid([]byte(raw)) {
		return invalidRequest("provider options must be a JSON object")
	}
	return nil
}
func registerRetentionCommand(request *RetentionRegisterRequest) ([]byte, error) {
	if request == nil {
		return nil, invalidRequest("register request required")
	}
	snapshot := *request
	if !retentionASCII(snapshot.Provider, 128, providerByte) || snapshot.DeadlineMs < 1 || snapshot.DeadlineMs > 30000 {
		return nil, invalidRequest("invalid retention registration")
	}
	if err := rawRetentionOptions(snapshot.OptionsJSON); err != nil {
		return nil, err
	}
	provider, _ := json.Marshal(snapshot.Provider)
	body := []byte(fmt.Sprintf("{\"provider\":%s,\"options\":%s,\"deadline_ms\":%d}", provider, snapshot.OptionsJSON, snapshot.DeadlineMs))
	if len(body) > 66048 {
		return nil, invalidRequest("retention body bound")
	}
	return body, nil
}
func buildRetentionCommand(request *RetentionBuildRequest) ([]byte, error) {
	snapshot := DefaultRetentionBuildRequest()
	if request != nil {
		snapshot = *request
	}
	if snapshot.DeadlineMs < 1 || snapshot.DeadlineMs > 604800000 {
		return nil, invalidRequest("retention build deadline")
	}
	for _, value := range []uint64{snapshot.MaximumWorkspaceBytes, snapshot.MaximumCombinedDeviceBytes, snapshot.MaximumOperationMemoryBytes,
		snapshot.MaximumCandidates, snapshot.MaximumLogicalIOBytes, snapshot.MaximumDeviceIOBytes, snapshot.MaximumMetadataOperations} {
		if value == 0 {
			return nil, invalidRequest("retention build nonzero limit required")
		}
	}
	return json.Marshal(snapshot)
}
func failRetentionCommand(request *RetentionFailRequest) ([]byte, error) {
	if request == nil {
		return nil, invalidRequest("fail request required")
	}
	snapshot := *request
	if !retentionASCII(snapshot.FailureCode, 64, func(value byte) bool {
		return value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || value == '_'
	}) ||
		snapshot.FailureCode[0] < 'A' || snapshot.FailureCode[0] > 'Z' || snapshot.DeadlineMs < 1 || snapshot.DeadlineMs > 30000 {
		return nil, invalidRequest("invalid retention failure")
	}
	return json.Marshal(snapshot)
}
func parseRetentionReceipt(body []byte, expected RetentionLifecycleState, generation uint64) (*RetentionWriteResponse, error) {
	if len(body) > 2048 {
		return nil, retentionProtocol()
	}
	value, err := decodeExactJSON(body)
	if err != nil {
		return nil, err
	}
	m, err := retentionObject(value, []string{"generation", "commit_seq"}, nil, []string{"idempotent_replay"}, []string{"state", "trace_id"})
	if err != nil {
		return nil, err
	}
	id, commit := m["generation"].(uint64), m["commit_seq"].(uint64)
	trace, ok := m["trace_id"].(string)
	if id == 0 || commit == 0 || m["state"] != string(expected) || generation != 0 && id != generation ||
		!ok || len(trace) < 1 || len(trace) > 128 || strings.TrimSpace(trace) != trace {
		return nil, retentionProtocol()
	}
	for _, value := range trace {
		if value < 32 || value == 127 {
			return nil, retentionProtocol()
		}
	}
	return &RetentionWriteResponse{Generation: id, State: expected, CommitSeq: commit, TraceID: trace, IdempotentReplay: m["idempotent_replay"].(bool)}, nil
}
func (client *Client) retentionWrite(ctx context.Context, endpoint Endpoint, body []byte, options RequestOptions, state RetentionLifecycleState, generation uint64) (*RetentionWriteResponse, error) {
	key := options.IdempotencyKey
	if strings.TrimSpace(key) != key || !retentionASCII(key, 512, func(value byte) bool { return value >= 32 && value < 127 }) {
		return nil, invalidRequest("invalid retention idempotency key")
	}
	response, err := client.doEncoded(ctx, endpoint, body, options)
	if err != nil {
		return nil, err
	}
	return parseRetentionReceipt(response.Body, state, generation)
}
func (client *Client) RegisterRetentionGeneration(ctx context.Context, key string, request *RetentionRegisterRequest) (*RetentionWriteResponse, error) {
	return client.RegisterRetentionGenerationWithOptions(ctx, request, RequestOptions{IdempotencyKey: key})
}
func (client *Client) RegisterRetentionGenerationWithOptions(ctx context.Context, request *RetentionRegisterRequest, options RequestOptions) (*RetentionWriteResponse, error) {
	body, err := registerRetentionCommand(request)
	if err != nil {
		return nil, err
	}
	return client.retentionWrite(ctx, RetentionRegisterEndpoint(), body, options, RetentionBuilding, 0)
}
func (client *Client) BuildRetentionGeneration(ctx context.Context, generation uint64, key string, request *RetentionBuildRequest) (*RetentionWriteResponse, error) {
	return client.BuildRetentionGenerationWithOptions(ctx, generation, request, RequestOptions{IdempotencyKey: key})
}
func (client *Client) BuildRetentionGenerationWithOptions(ctx context.Context, generation uint64, request *RetentionBuildRequest, options RequestOptions) (*RetentionWriteResponse, error) {
	endpoint, err := RetentionBuildEndpoint(generation)
	if err != nil {
		return nil, err
	}
	body, err := buildRetentionCommand(request)
	if err != nil {
		return nil, err
	}
	return client.retentionWrite(ctx, endpoint, body, options, RetentionReady, generation)
}
func (client *Client) FailRetentionGeneration(ctx context.Context, generation uint64, key string, request *RetentionFailRequest) (*RetentionWriteResponse, error) {
	return client.FailRetentionGenerationWithOptions(ctx, generation, request, RequestOptions{IdempotencyKey: key})
}
func (client *Client) FailRetentionGenerationWithOptions(ctx context.Context, generation uint64, request *RetentionFailRequest, options RequestOptions) (*RetentionWriteResponse, error) {
	endpoint, err := RetentionFailEndpoint(generation)
	if err != nil {
		return nil, err
	}
	body, err := failRetentionCommand(request)
	if err != nil {
		return nil, err
	}
	return client.retentionWrite(ctx, endpoint, body, options, RetentionFailed, generation)
}
