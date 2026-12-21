package cogniviumdb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	ProtocolVersion       = "1"
	ProtocolVersionHeader = "X-Cognivium-Protocol-Version"
	maxIdempotencyBytes   = 512
)

type Client struct {
	config validatedConfig
	http   *http.Client
}

type RequestOptions struct {
	IdempotencyKey      string
	Timeout             time.Duration
	ApprovalBearerToken string
}

func (options RequestOptions) String() string {
	approval := ""
	if options.ApprovalBearerToken != "" {
		approval = "[REDACTED]"
	}
	return fmt.Sprintf("RequestOptions{IdempotencyKey=%q, Timeout=%s, ApprovalBearerToken=%s}", options.IdempotencyKey, options.Timeout, approval)
}

func (options RequestOptions) GoString() string {
	return options.String()
}

type Response struct {
	Status          int
	ProtocolVersion string
	TraceID         string
	Body            []byte
}

func NewClient(config Config) (*Client, error) {
	validated, err := config.validate()
	if err != nil {
		return nil, err
	}
	return &Client{
		config: validated,
		http: &http.Client{
			Transport: validated.transport,
			Timeout:   validated.requestTimeout,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (client *Client) String() string {
	return fmt.Sprintf("CogniviumDBClient{baseURL=%s, bearerToken=[REDACTED]}", client.config.baseURL.Redacted())
}

func (client *Client) Do(ctx context.Context, endpoint Endpoint, body any, options RequestOptions) (*Response, error) {
	if err := client.validateCall(ctx, endpoint, body != nil, options); err != nil {
		return nil, err
	}
	var encoded []byte
	if body != nil {
		var err error
		encoded, err = json.Marshal(body)
		if err != nil {
			return nil, invalidRequest("request is not valid JSON: " + err.Error())
		}
	}
	return client.sendEncoded(ctx, endpoint, encoded, body != nil, options)
}

func (client *Client) validateCall(ctx context.Context, endpoint Endpoint, hasBody bool, options RequestOptions) error {
	if ctx == nil {
		return invalidRequest("context is required")
	}
	if endpoint.bodyPolicy == bodyRequired && !hasBody {
		return invalidRequest("this endpoint requires a JSON body")
	}
	if endpoint.bodyPolicy == bodyForbidden && hasBody {
		return invalidRequest("this endpoint does not accept a body")
	}
	return validateOptions(endpoint, options, client.config.requestTimeout)
}

func (client *Client) doEncoded(ctx context.Context, endpoint Endpoint, body []byte, options RequestOptions) (*Response, error) {
	if err := client.validateCall(ctx, endpoint, body != nil, options); err != nil {
		return nil, err
	}
	return client.sendEncoded(ctx, endpoint, body, body != nil, options)
}

func (client *Client) sendEncoded(ctx context.Context, endpoint Endpoint, encoded []byte, hasBody bool, options RequestOptions) (*Response, error) {
	if int64(len(encoded)) > client.config.maxRequestBytes {
		return nil, &ClientError{Kind: FailureRequestTooLarge, Message: fmt.Sprintf("request exceeds %d bytes", client.config.maxRequestBytes)}
	}
	requestURL := strings.TrimSuffix(client.config.baseURL.String(), "/") + endpoint.pathAndQuery
	request, err := http.NewRequestWithContext(ctx, endpoint.method, requestURL, bytes.NewReader(encoded))
	if err != nil {
		return nil, invalidRequest(err.Error())
	}
	// An idempotency header otherwise makes buffered POSTs replayable by net/http.
	// Unknown outcomes must be returned for explicit caller-controlled recovery.
	request.GetBody = nil
	request.Header.Set("Authorization", "Bearer "+client.config.bearerToken)
	request.Header.Set("Accept", "application/json")
	request.Header.Set("User-Agent", client.config.userAgent)
	request.Header.Set(ProtocolVersionHeader, ProtocolVersion)
	if hasBody {
		request.Header.Set("Content-Type", "application/json")
	}
	if options.IdempotencyKey != "" {
		request.Header.Set("Idempotency-Key", options.IdempotencyKey)
	}
	if options.ApprovalBearerToken != "" {
		request.Header.Set("X-Cognivium-Approval-Authorization", "Bearer "+options.ApprovalBearerToken)
	}
	timeout := options.Timeout
	if timeout == 0 {
		timeout = client.config.requestTimeout
	}
	requestContext, cancel := context.WithTimeout(request.Context(), timeout)
	defer cancel()
	request = request.WithContext(requestContext)
	response, err := client.http.Do(request)
	if err != nil {
		return nil, transportFailure(requestContext, err)
	}
	defer response.Body.Close()
	maximum := client.config.maxResponseBytes
	if endpoint.maxResponseBytes > 0 && endpoint.maxResponseBytes < maximum {
		maximum = endpoint.maxResponseBytes
	}
	if response.ContentLength > maximum {
		return nil, &ClientError{Kind: FailureResponseTooLarge, Message: fmt.Sprintf("response exceeds %d bytes", maximum)}
	}
	limited := io.LimitReader(response.Body, maximum+1)
	responseBody, err := io.ReadAll(limited)
	if err != nil {
		return nil, transportFailure(requestContext, err)
	}
	if int64(len(responseBody)) > maximum {
		return nil, &ClientError{Kind: FailureResponseTooLarge, Message: fmt.Sprintf("response exceeds %d bytes", maximum)}
	}
	version := response.Header.Get(ProtocolVersionHeader)
	if version != ProtocolVersion {
		return nil, &ClientError{Kind: FailureProtocol, Message: fmt.Sprintf("unsupported or missing response protocol version %q", version)}
	}
	if len(responseBody) != 0 && mediaType(response.Header.Get("Content-Type")) != "application/json" {
		return nil, &ClientError{Kind: FailureProtocol, Message: "non-empty response is not application/json"}
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, decodeAPIError(response.StatusCode, responseBody)
	}
	return &Response{
		Status:          response.StatusCode,
		ProtocolVersion: version,
		TraceID:         response.Header.Get("X-Request-ID"),
		Body:            responseBody,
	}, nil
}

func transportFailure(ctx context.Context, err error) *ClientError {
	kind := FailureTransport
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		kind = FailureTimeout
	}
	return &ClientError{Kind: kind, Message: err.Error(), Cause: err}
}

func (client *Client) DoJSON(ctx context.Context, endpoint Endpoint, request, destination any, options RequestOptions) error {
	response, err := client.Do(ctx, endpoint, request, options)
	if err != nil {
		return err
	}
	if destination == nil {
		return invalidRequest("response destination is required")
	}
	if !utf8.Valid(response.Body) {
		return &ClientError{Kind: FailureProtocol, Message: "response is not valid UTF-8"}
	}
	if err := json.Unmarshal(response.Body, destination); err != nil {
		return &ClientError{Kind: FailureProtocol, Message: "response is not valid JSON", Cause: err}
	}
	return nil
}

func (client *Client) Ingest(ctx context.Context, key string, request, destination any) error {
	return client.DoJSON(ctx, IngestEndpoint(), request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) Query(ctx context.Context, request, destination any) error {
	return client.DoJSON(ctx, QueryEndpoint(), request, destination, RequestOptions{})
}

func (client *Client) QuerySQL(ctx context.Context, request, destination any) error {
	return client.DoJSON(ctx, QuerySQLEndpoint(), request, destination, RequestOptions{})
}

func (client *Client) QueryPage(ctx context.Context, request, destination any) error {
	return client.DoJSON(ctx, QueryPageEndpoint(), request, destination, RequestOptions{})
}

func (client *Client) GraphRAG(ctx context.Context, request, destination any) error {
	return client.DoJSON(ctx, GraphRAGEndpoint(), request, destination, RequestOptions{})
}

func (client *Client) BuildIndexGeneration(ctx context.Context, key string, request, destination any) error {
	return client.DoJSON(ctx, BuildIndexGenerationEndpoint(), request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) ActiveIndexGeneration(ctx context.Context, indexID string, destination any) error {
	endpoint, err := ActiveIndexGenerationEndpoint(indexID)
	if err != nil {
		return invalidRequest(err.Error())
	}
	return client.DoJSON(ctx, endpoint, nil, destination, RequestOptions{})
}

func (client *Client) IndexGeneration(ctx context.Context, indexID string, generation uint64, destination any) error {
	endpoint, err := IndexGenerationEndpoint(indexID, generation)
	if err != nil {
		return invalidRequest(err.Error())
	}
	return client.DoJSON(ctx, endpoint, nil, destination, RequestOptions{})
}

func (client *Client) ActivateIndexGeneration(ctx context.Context, indexID, key string, request, destination any) error {
	return client.indexMutation(ctx, ActivateIndexGenerationEndpoint, indexID, key, request, destination)
}

func (client *Client) RollbackIndexGeneration(ctx context.Context, indexID, key string, request, destination any) error {
	return client.indexMutation(ctx, RollbackIndexGenerationEndpoint, indexID, key, request, destination)
}

func (client *Client) ReclaimIndexGenerations(ctx context.Context, indexID, key string, request, destination any) error {
	return client.indexMutation(ctx, ReclaimIndexGenerationsEndpoint, indexID, key, request, destination)
}

func (client *Client) indexMutation(ctx context.Context, resolve func(string) (Endpoint, error), indexID, key string, request, destination any) error {
	endpoint, err := resolve(indexID)
	if err != nil {
		return invalidRequest(err.Error())
	}
	return client.DoJSON(ctx, endpoint, request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) VerifyAnswer(ctx context.Context, request, destination any) error {
	return client.DoJSON(ctx, VerifyAnswerEndpoint(), request, destination, RequestOptions{})
}

func (client *Client) UpsertResource(ctx context.Context, key string, request, destination any) error {
	return client.DoJSON(ctx, UpsertResourceEndpoint(), request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) GetResource(ctx context.Context, id string, snapshotSeq *uint64, destination any) error {
	endpoint, err := GetResourceEndpoint(id, snapshotSeq)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, nil, destination, RequestOptions{})
}

func (client *Client) DeleteResource(ctx context.Context, id, key string, request, destination any) error {
	endpoint, err := DeleteResourceEndpoint(id)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) SearchResources(ctx context.Context, request, destination any) error {
	return client.DoJSON(ctx, SearchResourcesEndpoint(), request, destination, RequestOptions{})
}

func (client *Client) UpsertMemory(ctx context.Context, key string, request, destination any) error {
	return client.DoJSON(ctx, UpsertMemoryEndpoint(), request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) ListMemories(ctx context.Context, agentID string, destination any) error {
	endpoint, err := ListMemoriesEndpoint(agentID)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, nil, destination, RequestOptions{})
}

func (client *Client) SearchMemories(ctx context.Context, request, destination any) error {
	return client.DoJSON(ctx, SearchMemoriesEndpoint(), request, destination, RequestOptions{})
}

func (client *Client) ReapExpiredMemories(ctx context.Context, key string, request, destination any) error {
	return client.DoJSON(ctx, ReapExpiredMemoriesEndpoint(), request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) ReapRetainedArtifacts(ctx context.Context, request, destination any) error {
	return client.DoJSON(ctx, ReapRetainedArtifactsEndpoint(), request, destination, RequestOptions{})
}

func (client *Client) GetDeletionRecord(ctx context.Context, id string, destination any) error {
	endpoint, err := GetDeletionRecordEndpoint(id)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, nil, destination, RequestOptions{})
}

func (client *Client) EstablishDeletionHold(ctx context.Context, id, approvalBearerToken string, request, destination any) error {
	endpoint, err := EstablishDeletionHoldEndpoint(id)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, request, destination, RequestOptions{ApprovalBearerToken: approvalBearerToken})
}

func (client *Client) ReleaseDeletionHold(ctx context.Context, id, approvalBearerToken string, request, destination any) error {
	endpoint, err := ReleaseDeletionHoldEndpoint(id)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, request, destination, RequestOptions{ApprovalBearerToken: approvalBearerToken})
}

func (client *Client) DeleteMemory(ctx context.Context, id, key string, request, destination any) error {
	endpoint, err := DeleteMemoryEndpoint(id)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) RecordMemoryFeedback(ctx context.Context, key string, request, destination any) error {
	return client.DoJSON(ctx, RecordMemoryFeedbackEndpoint(), request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) RecordReviewedMemoryFeedback(ctx context.Context, key string, request, destination any) error {
	return client.DoJSON(ctx, RecordReviewedMemoryFeedbackEndpoint(), request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) SearchMemoryFeedback(ctx context.Context, request, destination any) error {
	return client.DoJSON(ctx, SearchMemoryFeedbackEndpoint(), request, destination, RequestOptions{})
}

func (client *Client) GetMemoryFeedback(ctx context.Context, id string, destination any) error {
	endpoint, err := GetMemoryFeedbackEndpoint(id)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, nil, destination, RequestOptions{})
}

func (client *Client) AdjudicateMemoryFeedback(ctx context.Context, id, key string, request, destination any) error {
	endpoint, err := AdjudicateMemoryFeedbackEndpoint(id)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) GetMemoryFeedbackAdjudication(ctx context.Context, id string, destination any) error {
	endpoint, err := GetMemoryFeedbackAdjudicationEndpoint(id)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, nil, destination, RequestOptions{})
}

func (client *Client) SearchMemoryFeedbackAdjudications(ctx context.Context, id string, request, destination any) error {
	endpoint, err := SearchMemoryFeedbackAdjudicationsEndpoint(id)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, request, destination, RequestOptions{})
}

func (client *Client) ConsolidateMemory(ctx context.Context, key string, request, destination any) error {
	return client.DoJSON(ctx, ConsolidateMemoryEndpoint(), request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) GetMemoryConsolidation(ctx context.Context, id string, destination any) error {
	endpoint, err := GetMemoryConsolidationEndpoint(id)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, nil, destination, RequestOptions{})
}

func (client *Client) Outbox(ctx context.Context, consumer string, afterSeq *uint64, limit int, destination any) error {
	endpoint, err := OutboxEndpoint(consumer, afterSeq, limit)
	if err != nil {
		return err
	}
	return client.DoJSON(ctx, endpoint, nil, destination, RequestOptions{})
}

func (client *Client) AckOutbox(ctx context.Context, key string, request, destination any) error {
	return client.DoJSON(ctx, AckOutboxEndpoint(), request, destination, RequestOptions{IdempotencyKey: key})
}

func (client *Client) CloseIdleConnections() {
	client.http.CloseIdleConnections()
}

func validateOptions(endpoint Endpoint, options RequestOptions, configuredTimeout time.Duration) error {
	key := options.IdempotencyKey
	if key != "" && (len(key) > maxIdempotencyBytes || containsControl(key)) {
		return invalidRequest("idempotency key must be 1..=512 bytes without control characters")
	}
	if endpoint.requiresIdempotency && key == "" {
		return invalidRequest("this endpoint requires an idempotency key")
	}
	if !endpoint.requiresIdempotency && key != "" {
		return invalidRequest("idempotency key is not accepted by this endpoint")
	}
	approval := options.ApprovalBearerToken
	if approval != "" && !validBearerCredential(approval) {
		return invalidRequest("approval bearer token must contain 8..=16384 bytes from the portable credential alphabet")
	}
	if endpoint.requiresApproval && approval == "" {
		return invalidRequest("this endpoint requires an approval bearer token")
	}
	if !endpoint.requiresApproval && approval != "" {
		return invalidRequest("approval bearer token is not accepted by this endpoint")
	}
	if options.Timeout < 0 || options.Timeout > configuredTimeout {
		return invalidRequest("request timeout must be positive and not exceed the client timeout")
	}
	return nil
}

func invalidRequest(message string) error {
	return &ClientError{Kind: FailureInvalidRequest, Message: message}
}

func mediaType(value string) string {
	if separator := strings.IndexByte(value, ';'); separator >= 0 {
		value = value[:separator]
	}
	return strings.TrimSpace(strings.ToLower(value))
}
