package cogniviumdb

import (
	"encoding/json"
	"fmt"
	"unicode/utf8"
)

type FailureKind string

const (
	FailureTimeout          FailureKind = "timeout"
	FailureCancelled        FailureKind = "cancelled"
	FailureTransport        FailureKind = "transport"
	FailureProtocol         FailureKind = "protocol"
	FailureInvalidRequest   FailureKind = "invalid_request"
	FailureRequestTooLarge  FailureKind = "request_too_large"
	FailureResponseTooLarge FailureKind = "response_too_large"
)

type ClientError struct {
	Kind    FailureKind
	Message string
	Cause   error
}

func (failure *ClientError) Error() string {
	return fmt.Sprintf("cognivium client %s: %s", failure.Kind, failure.Message)
}

func (failure *ClientError) Unwrap() error { return failure.Cause }

type APIError struct {
	Status    int
	Code      string
	Retryable bool
	Message   string
	TraceID   string
	Details   map[string]string
	RawBody   []byte
}

func (failure *APIError) Error() string {
	return fmt.Sprintf("CogniviumDB HTTP %d %s (trace %s)", failure.Status, failure.Code, failure.TraceID)
}

type errorEnvelope struct {
	Code      string            `json:"code"`
	Retryable *bool             `json:"retryable"`
	Message   string            `json:"message"`
	TraceID   string            `json:"trace_id"`
	Details   map[string]string `json:"details"`
}

func decodeAPIError(status int, body []byte) error {
	if !utf8.Valid(body) {
		return &ClientError{Kind: FailureProtocol, Message: fmt.Sprintf("HTTP %d error body is not valid UTF-8", status)}
	}
	var envelope errorEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil || envelope.Code == "" || envelope.Message == "" || envelope.TraceID == "" || envelope.Retryable == nil {
		return &ClientError{Kind: FailureProtocol, Message: fmt.Sprintf("HTTP %d did not contain a valid error envelope", status), Cause: err}
	}
	copyOfBody := append([]byte(nil), body...)
	return &APIError{
		Status:    status,
		Code:      envelope.Code,
		Retryable: *envelope.Retryable,
		Message:   envelope.Message,
		TraceID:   envelope.TraceID,
		Details:   envelope.Details,
		RawBody:   copyOfBody,
	}
}
