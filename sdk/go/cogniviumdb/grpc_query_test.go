package cogniviumdb

import (
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func grpcTestValidatedConfig(t *testing.T) validatedConfig {
	t.Helper()
	config, err := (Config{
		BaseURL:        "https://db.example:8443",
		BearerToken:    "secret-token",
		RequestTimeout: 30 * time.Second,
	}).validate()
	if err != nil {
		t.Fatal(err)
	}
	return config
}

func TestGRPCRequestMetadataAndOptionsAreFixedAndBounded(t *testing.T) {
	prepared, err := prepareGRPCStream(grpcTestValidatedConfig(t), map[string]any{
		"deadline_ms": 30000,
		"cypher":      "RETURN 1",
	}, GRPCStreamOptions{
		Purpose:        "research",
		Workspace:      "space-a",
		PageRows:       7,
		Execution:      QueryExecutionStreaming,
		MaxPages:       8,
		MaxRows:        9,
		MaxStreamBytes: 4096,
		Timeout:        1234 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	want := http.Header{
		"Authorization":         {"Bearer secret-token"},
		"Content-Type":          {"application/grpc+proto"},
		"Grpc-Encoding":         {"identity"},
		"Grpc-Timeout":          {"1234m"},
		"Te":                    {"trailers"},
		"User-Agent":            {"cognivium-go/0.1.0"},
		"X-Cognivium-Purpose":   {"research"},
		"X-Cognivium-Workspace": {"space-a"},
	}
	if prepared.url != "https://db.example:8443"+grpcMethodPath || !reflect.DeepEqual(prepared.header, want) ||
		prepared.timeout != 1234*time.Millisecond || prepared.maxPages != 8 || prepared.maxRows != 9 ||
		prepared.maxStreamBytes != 4096 || len(prepared.frame) < 6 || prepared.frame[0] != 0 {
		t.Fatalf("unexpected prepared stream: %+v headers=%#v", prepared, prepared.header)
	}
}

func TestGRPCQueryValidationFailsBeforeTransport(t *testing.T) {
	config := grpcTestValidatedConfig(t)
	invalidUTF8 := string([]byte{0xff})
	for name, testCase := range map[string]struct {
		query   map[string]any
		options GRPCStreamOptions
	}{
		"nil-query":       {nil, GRPCStreamOptions{}},
		"invalid-utf8":    {map[string]any{"cypher": invalidUTF8}, GRPCStreamOptions{}},
		"non-finite":      {map[string]any{"value": math.NaN()}, GRPCStreamOptions{}},
		"custom-value":    {map[string]any{"value": struct{}{}}, GRPCStreamOptions{}},
		"execution":       {map[string]any{}, GRPCStreamOptions{Execution: "invalid"}},
		"leading-purpose": {map[string]any{}, GRPCStreamOptions{Purpose: " leading"}},
		"timeout-growth":  {map[string]any{}, GRPCStreamOptions{Timeout: 31 * time.Second}},
		"stream-bytes":    {map[string]any{}, GRPCStreamOptions{MaxStreamBytes: -1}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := prepareGRPCStream(config, testCase.query, testCase.options); err == nil {
				t.Fatal("invalid request accepted")
			}
		})
	}
}

func grpcResponse(headers http.Header) *http.Response {
	return &http.Response{StatusCode: http.StatusOK, ProtoMajor: 2, ProtoMinor: 0, Header: headers}
}

func TestGRPCResponseHeadersAndTerminalStatusAreCanonical(t *testing.T) {
	if err := validateGRPCResponseHeaders(grpcResponse(http.Header{"Content-Type": {"application/grpc+proto"}})); err != nil {
		t.Fatal(err)
	}
	if err := grpcTerminalError(http.Header{}, http.Header{"Grpc-Status": {"0"}}); err != nil {
		t.Fatal(err)
	}
	for name, response := range map[string]*http.Response{
		"http-status":  grpcResponse(http.Header{"Content-Type": {"application/grpc+proto"}}),
		"content-type": grpcResponse(http.Header{"Content-Type": {"application/json"}}),
		"compression":  grpcResponse(http.Header{"Content-Type": {"application/grpc"}, "Grpc-Encoding": {"gzip"}}),
		"http-one":     {StatusCode: http.StatusOK, ProtoMajor: 1, Header: http.Header{"Content-Type": {"application/grpc"}}},
	} {
		t.Run(name, func(t *testing.T) {
			if name == "http-status" {
				response.StatusCode = http.StatusServiceUnavailable
			}
			if err := validateGRPCResponseHeaders(response); err == nil {
				t.Fatal("invalid response accepted")
			}
		})
	}
	for name, testCase := range map[string]struct {
		initial  http.Header
		trailers http.Header
	}{
		"missing":   {http.Header{}, http.Header{}},
		"duplicate": {http.Header{"Grpc-Status": {"0"}}, http.Header{"Grpc-Status": {"0"}}},
		"array":     {http.Header{}, http.Header{"Grpc-Status": {"0", "0"}}},
		"canonical": {http.Header{}, http.Header{"Grpc-Status": {"00"}}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := grpcTerminalError(testCase.initial, testCase.trailers); err == nil {
				t.Fatal("invalid terminal status accepted")
			}
		})
	}
}

func TestGRPCServerErrorsAreLowCardinality(t *testing.T) {
	err := grpcTerminalError(http.Header{}, http.Header{
		"Grpc-Status":  {"8"},
		"Grpc-Message": {"QUERY_RESULT_MEMORY"},
	})
	var server *GRPCServerError
	if !errors.As(err, &server) || server.Status != GRPCStatusResourceExhausted || !server.Retryable ||
		server.ResourceCode != "QUERY_RESULT_MEMORY" {
		t.Fatalf("unexpected resource error: %#v", err)
	}
	secret := "internal-secret-diagnostic"
	err = grpcTerminalError(http.Header{}, http.Header{"Grpc-Status": {"14"}, "Grpc-Message": {secret}})
	if !errors.As(err, &server) || server.Status != GRPCStatusUnavailable || server.ResourceCode != "" ||
		server.Error() == "" || strings.Contains(server.Error(), secret) {
		t.Fatalf("diagnostic leaked or status lost: %#v", err)
	}
}

func TestGRPCClientRequiresOwnedMTLSAndConcurrentCloseIsIdempotent(t *testing.T) {
	certificate, key := tlsFixture(t, "localhost")
	base := Config{
		BaseURL:               "https://localhost:8443",
		BearerToken:           "secret-token",
		ServerCAFile:          certificate,
		ClientCertificateFile: certificate,
		ClientPrivateKeyFile:  key,
		ServerName:            "localhost",
	}
	client, err := NewGRPCQueryClient(base, GRPCQueryClientOptions{MaxConcurrentStreams: 1, CloseTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if client.transport.Proxy != nil || !client.transport.DisableCompression || !client.transport.ForceAttemptHTTP2 ||
		client.transport.MaxConnsPerHost != 1 {
		t.Fatalf("unsafe gRPC transport: %+v", client.transport)
	}
	var wait sync.WaitGroup
	errorsSeen := make(chan error, 8)
	for index := 0; index < 8; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			errorsSeen <- client.Close()
		}()
	}
	wait.Wait()
	close(errorsSeen)
	for closeErr := range errorsSeen {
		if closeErr != nil {
			t.Fatal(closeErr)
		}
	}
	if _, err := client.StreamPages(context.Background(), map[string]any{"cypher": "RETURN 1"}, GRPCStreamOptions{}); err == nil {
		t.Fatal("closed client accepted a stream")
	}
	for name, config := range map[string]Config{
		"missing-mtls": {BaseURL: "https://localhost:8443", BearerToken: "secret-token"},
		"custom-transport": func() Config {
			value := base
			value.Transport = http.DefaultTransport
			return value
		}(),
	} {
		t.Run(name, func(t *testing.T) {
			if candidate, err := NewGRPCQueryClient(config, GRPCQueryClientOptions{}); err == nil {
				_ = candidate.Close()
				t.Fatal("unsafe gRPC client configuration accepted")
			}
		})
	}
}

type blockingGRPCBody struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (body *blockingGRPCBody) Read([]byte) (int, error) { return 0, io.EOF }

func (body *blockingGRPCBody) Close() error {
	body.once.Do(func() { close(body.started) })
	<-body.release
	return nil
}

func TestGRPCClientCloseDeadlineBoundsBlockedBodyCleanup(t *testing.T) {
	body := &blockingGRPCBody{started: make(chan struct{}), release: make(chan struct{})}
	client := &GRPCQueryClient{
		transport:     &http.Transport{},
		closeTimeout:  5 * time.Millisecond,
		active:        make(map[*GRPCPageStream]struct{}),
		activeChanged: make(chan struct{}, 1),
		closeDone:     make(chan struct{}),
	}
	ctx, cancel := context.WithCancel(context.Background())
	stream := &GRPCPageStream{
		client:   client,
		context:  ctx,
		cancel:   cancel,
		response: &http.Response{Body: body},
	}
	client.active[stream] = struct{}{}
	started := time.Now()
	err := client.Close()
	var failure *ClientError
	if !errors.As(err, &failure) || failure.Kind != FailureTimeout || time.Since(started) > time.Second {
		t.Fatalf("close deadline classification or duration: %v after %s", err, time.Since(started))
	}
	select {
	case <-body.started:
	case <-time.After(time.Second):
		t.Fatal("stream cleanup did not start")
	}
	close(body.release)
	select {
	case <-client.activeChanged:
	case <-time.After(time.Second):
		t.Fatal("released body did not return stream ownership")
	}
}

func TestGRPCContextCancellationReleasesUnconsumedStream(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	client := &GRPCQueryClient{
		active:        make(map[*GRPCPageStream]struct{}),
		activeChanged: make(chan struct{}, 1),
	}
	stream := &GRPCPageStream{client: client, context: ctx, cancel: cancel}
	client.active[stream] = struct{}{}
	stream.watchContext()
	cancel()
	select {
	case <-client.activeChanged:
	case <-time.After(time.Second):
		t.Fatal("context cancellation did not release the stream")
	}
	client.mutex.Lock()
	remaining := len(client.active)
	client.mutex.Unlock()
	if remaining != 0 {
		t.Fatalf("active streams after cancellation: %d", remaining)
	}
	_, err := stream.Recv()
	var failure *ClientError
	if !errors.As(err, &failure) || failure.Kind != FailureCancelled || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation classification: %#v", err)
	}
}
