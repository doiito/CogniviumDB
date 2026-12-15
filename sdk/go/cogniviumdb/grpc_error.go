package cogniviumdb

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

const (
	grpcMaximumHeaderPairs      = 64
	grpcMaximumHeaderValueBytes = 8192
)

type GRPCStatus string

const (
	GRPCStatusCancelled          GRPCStatus = "CANCELLED"
	GRPCStatusUnknown            GRPCStatus = "UNKNOWN"
	GRPCStatusInvalidArgument    GRPCStatus = "INVALID_ARGUMENT"
	GRPCStatusDeadlineExceeded   GRPCStatus = "DEADLINE_EXCEEDED"
	GRPCStatusNotFound           GRPCStatus = "NOT_FOUND"
	GRPCStatusAlreadyExists      GRPCStatus = "ALREADY_EXISTS"
	GRPCStatusPermissionDenied   GRPCStatus = "PERMISSION_DENIED"
	GRPCStatusResourceExhausted  GRPCStatus = "RESOURCE_EXHAUSTED"
	GRPCStatusFailedPrecondition GRPCStatus = "FAILED_PRECONDITION"
	GRPCStatusAborted            GRPCStatus = "ABORTED"
	GRPCStatusOutOfRange         GRPCStatus = "OUT_OF_RANGE"
	GRPCStatusUnimplemented      GRPCStatus = "UNIMPLEMENTED"
	GRPCStatusInternal           GRPCStatus = "INTERNAL"
	GRPCStatusUnavailable        GRPCStatus = "UNAVAILABLE"
	GRPCStatusDataLoss           GRPCStatus = "DATA_LOSS"
	GRPCStatusUnauthenticated    GRPCStatus = "UNAUTHENTICATED"
)

type GRPCServerError struct {
	Status       GRPCStatus
	Retryable    bool
	ResourceCode string
}

func (failure *GRPCServerError) Error() string {
	if failure.ResourceCode == "" {
		return fmt.Sprintf("CogniviumDB gRPC %s", failure.Status)
	}
	return fmt.Sprintf("CogniviumDB gRPC %s (%s)", failure.Status, failure.ResourceCode)
}

var grpcStatusNames = [...]GRPCStatus{
	"",
	GRPCStatusCancelled,
	GRPCStatusUnknown,
	GRPCStatusInvalidArgument,
	GRPCStatusDeadlineExceeded,
	GRPCStatusNotFound,
	GRPCStatusAlreadyExists,
	GRPCStatusPermissionDenied,
	GRPCStatusResourceExhausted,
	GRPCStatusFailedPrecondition,
	GRPCStatusAborted,
	GRPCStatusOutOfRange,
	GRPCStatusUnimplemented,
	GRPCStatusInternal,
	GRPCStatusUnavailable,
	GRPCStatusDataLoss,
	GRPCStatusUnauthenticated,
}

var grpcResourceCodes = map[string]struct{}{
	"QUERY_RESULT_MEMORY":         {},
	"QUERY_WIRE_MEMORY":           {},
	"QUERY_GRPC_FRAME_MEMORY":     {},
	"SECURITY_QUERY_BUDGET":       {},
	"SECURITY_QUERY_ROWS":         {},
	"QUERY_PAGE_CAPACITY":         {},
	"ORDERED_IDENTITY_STALE":      {},
	"OBJECT_POLICY_READ_BUSY":     {},
	"OBJECT_LABEL_READ_BUSY":      {},
	"OBJECT_SECURITY_HEALTH_BUSY": {},
}

func validateGRPCResponseHeaders(response *http.Response) error {
	if response == nil || response.StatusCode != http.StatusOK {
		return grpcProtocol("gRPC response did not use HTTP status 200")
	}
	if response.ProtoMajor != 2 {
		return grpcProtocol("gRPC response did not use HTTP/2")
	}
	if err := validateGRPCHeaderBlock(response.Header); err != nil {
		return err
	}
	contentType, present, err := singleGRPCHeader(response.Header, "Content-Type")
	if err != nil || !present {
		return grpcProtocol("gRPC response omitted a canonical content type")
	}
	media := mediaType(contentType)
	if media != "application/grpc" && media != "application/grpc+proto" {
		return grpcProtocol("gRPC response has an invalid content type")
	}
	encoding, present, err := singleGRPCHeader(response.Header, "Grpc-Encoding")
	if err != nil {
		return err
	}
	if present && encoding != "identity" {
		return grpcProtocol("compressed gRPC responses are not accepted")
	}
	return nil
}

func grpcTerminalError(initial, trailers http.Header) error {
	if err := validateGRPCHeaderBlock(initial); err != nil {
		return err
	}
	if err := validateGRPCHeaderBlock(trailers); err != nil {
		return err
	}
	initialStatus, initialPresent, err := singleGRPCHeader(initial, "Grpc-Status")
	if err != nil {
		return err
	}
	trailerStatus, trailerPresent, err := singleGRPCHeader(trailers, "Grpc-Status")
	if err != nil {
		return err
	}
	if initialPresent && trailerPresent {
		return grpcProtocol("gRPC response repeated its terminal status")
	}
	text := trailerStatus
	source := trailers
	if initialPresent {
		text = initialStatus
		source = initial
	}
	if !initialPresent && !trailerPresent {
		return grpcProtocol("gRPC response omitted a canonical terminal status")
	}
	code, valid := canonicalGRPCStatusCode(text)
	if !valid {
		return grpcProtocol("gRPC response terminal status is not canonical")
	}
	if code == 0 {
		return nil
	}
	status := grpcStatusNames[code]
	switch status {
	case GRPCStatusCancelled:
		return &ClientError{Kind: FailureCancelled, Message: "gRPC query request was cancelled"}
	case GRPCStatusDeadlineExceeded:
		return &ClientError{Kind: FailureTimeout, Message: "gRPC query request deadline expired"}
	}
	message, messagePresent, err := singleGRPCHeader(source, "Grpc-Message")
	if err != nil {
		return err
	}
	resourceCode := ""
	if status == GRPCStatusResourceExhausted && messagePresent && len(message) <= 256 {
		if decoded, decodeErr := url.PathUnescape(message); decodeErr == nil {
			if _, accepted := grpcResourceCodes[decoded]; accepted {
				resourceCode = decoded
			}
		}
	}
	retryable := status == GRPCStatusAborted || status == GRPCStatusResourceExhausted || status == GRPCStatusUnavailable
	return &GRPCServerError{Status: status, Retryable: retryable, ResourceCode: resourceCode}
}

func validateGRPCHeaderBlock(header http.Header) error {
	pairs := 0
	for _, values := range header {
		pairs += len(values)
		if len(values) > 1 {
			return grpcProtocol("gRPC response repeated a header value")
		}
		for _, value := range values {
			if len(value) > grpcMaximumHeaderValueBytes || containsControl(value) {
				return grpcProtocol("gRPC response header value exceeded its boundary")
			}
		}
	}
	if pairs > grpcMaximumHeaderPairs {
		return grpcProtocol("gRPC response header count exceeded its boundary")
	}
	return nil
}

func singleGRPCHeader(header http.Header, name string) (string, bool, error) {
	values := header.Values(name)
	if len(values) == 0 {
		return "", false, nil
	}
	if len(values) != 1 || values[0] == "" || len(values[0]) > grpcMaximumHeaderValueBytes || containsControl(values[0]) {
		return "", false, grpcProtocol("gRPC response has an invalid " + strings.ToLower(name))
	}
	return values[0], true, nil
}

func canonicalGRPCStatusCode(value string) (int, bool) {
	if len(value) == 1 && value[0] >= '0' && value[0] <= '9' {
		return int(value[0] - '0'), true
	}
	if len(value) == 2 && value[0] == '1' && value[1] >= '0' && value[1] <= '6' {
		return 10 + int(value[1]-'0'), true
	}
	return 0, false
}

func grpcContextError(ctx context.Context) error {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return &ClientError{Kind: FailureTimeout, Message: "gRPC query request deadline expired", Cause: context.DeadlineExceeded}
	}
	return &ClientError{Kind: FailureCancelled, Message: "gRPC query request was cancelled", Cause: context.Canceled}
}

func grpcTransportError(ctx context.Context) error {
	if ctx.Err() != nil {
		return grpcContextError(ctx)
	}
	return &ClientError{Kind: FailureTransport, Message: "gRPC HTTP/2 transport failed"}
}

func grpcProtocol(message string) error {
	return &ClientError{Kind: FailureProtocol, Message: message}
}

func grpcResponseTooLarge(maximum int64) error {
	return &ClientError{Kind: FailureResponseTooLarge, Message: fmt.Sprintf("gRPC response exceeds %d bytes", maximum)}
}
