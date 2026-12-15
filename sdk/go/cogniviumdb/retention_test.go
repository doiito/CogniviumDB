package cogniviumdb

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

func retentionFixture(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	body, err := os.ReadFile("../../contract/v1-retention-read.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture map[string]json.RawMessage
	if err := json.Unmarshal(body, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}
func retentionValue(t *testing.T, body []byte) any {
	t.Helper()
	value, err := decodeExactJSON(body)
	if err != nil {
		t.Fatal(err)
	}
	return value
}
func retentionBytes(t *testing.T, value any) []byte {
	t.Helper()
	body, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return body
}
func requireRetentionKind(t *testing.T, err error, expected FailureKind) {
	t.Helper()
	var failure *ClientError
	if !errors.As(err, &failure) || failure.Kind != expected {
		t.Fatalf("expected %s, got %v", expected, err)
	}
}

func TestRetentionGoldenAndMaximumPage(t *testing.T) {
	fixture := retentionFixture(t)
	var endpoints []struct {
		Path string `json:"path_and_query"`
	}
	if err := json.Unmarshal(fixture["endpoints"], &endpoints); err != nil {
		t.Fatal(err)
	}
	page, err := RetentionGenerationsEndpoint(DefaultRetentionGenerationsRequest())
	if err != nil || page.pathAndQuery != endpoints[0].Path {
		t.Fatalf("page %v %v", page, err)
	}
	get, err := RetentionGenerationEndpoint(math.MaxUint64, DefaultRetentionReadRequest())
	if err != nil || get.pathAndQuery != endpoints[1].Path {
		t.Fatalf("get %v %v", get, err)
	}
	healthEndpoint, err := RetentionHealthEndpoint(DefaultRetentionReadRequest())
	if err != nil || healthEndpoint.pathAndQuery != endpoints[2].Path {
		t.Fatalf("health %v %v", healthEndpoint, err)
	}
	for _, endpoint := range []Endpoint{page, get, healthEndpoint} {
		if endpoint.method != "GET" || endpoint.requiresIdempotency || endpoint.requiresApproval || endpoint.bodyPolicy != bodyForbidden {
			t.Fatal("read-only endpoint contract")
		}
	}
	metadata, err := parseRetentionMetadata(retentionValue(t, fixture["metadata"]))
	if err != nil || metadata.Generation != math.MaxUint64 || metadata.TargetSeq != math.MaxUint64 || metadata.ArtifactBytes != nil {
		t.Fatalf("metadata %+v %v", metadata, err)
	}
	health, err := parseRetentionHealth(retentionValue(t, fixture["health"]))
	if err != nil || health.CatalogRevision != math.MaxUint64 || health.ProviderConfigBytes != math.MaxUint64 {
		t.Fatalf("health %+v %v", health, err)
	}
	request := DefaultRetentionGenerationsRequest()
	request.State = RetentionRetired
	result, err := parseRetentionPage(retentionValue(t, fixture["empty_filtered_page"]), request)
	if err != nil || len(result.Rows) != 0 || result.Examined != 1 || result.Continuation == nil {
		t.Fatalf("empty page %+v %v", result, err)
	}
	request.Continuation = *result.Continuation
	endpoint, err := RetentionGenerationsEndpoint(request)
	if err != nil || !strings.Contains(endpoint.pathAndQuery, "18446744073709551615") {
		t.Fatalf("exact cursor %v %v", endpoint, err)
	}
	terminal := map[string]any{"rows": []any{}, "revision": uint64(math.MaxUint64), "examined": uint64(0), "continuation": nil}
	if _, err := parseRetentionPage(terminal, request); err != nil {
		t.Fatal(err)
	}
	request = DefaultRetentionGenerationsRequest()
	request.Limit, request.MaximumExamined, request.MaximumOutputBytes = 256, 4096, 131072
	rows := make([]any, 256)
	for i := range rows {
		row := retentionValue(t, fixture["metadata"]).(map[string]any)
		row["generation"] = uint64(i + 1)
		rows[i] = row
	}
	body := retentionBytes(t, map[string]any{"rows": rows, "revision": uint64(math.MaxUint64), "examined": uint64(4096), "continuation": nil})
	if len(body) > 131072 {
		t.Fatal("test page too large")
	}
	body = append(body, []byte(strings.Repeat(" ", 131072-len(body)))...)
	maximal, err := parseRetentionPage(retentionValue(t, body), request)
	if err != nil || len(maximal.Rows) != 256 || maximal.Examined != 4096 {
		t.Fatalf("maximal %v", err)
	}
	_, err = decodeExactJSON(append(body, ' '))
	requireRetentionKind(t, err, FailureProtocol)
}

func TestRetentionExactJSONRejects(t *testing.T) {
	cases := map[string]string{
		"overflow": "{\"n\":18446744073709551616}", "negative": "{\"n\":-1}",
		"negative-zero": "{\"n\":-0}", "float": "{\"n\":1.0}", "exponent": "{\"n\":1e0}",
		"leading-zero": "{\"n\":01}", "duplicate-null": "{\"n\":null,\"n\":1}",
		"escaped-duplicate": "{\"n\":1,\"\\u006e\":2}", "trailing": "{}{}",
		"invalid-utf8": "{\"n\":\"\xff\"}", "depth": strings.Repeat("[", 17) + strings.Repeat("]", 17),
		"nodes": "[" + strings.Repeat("0,", 16384) + "0]", "malformed": "{\"n\":}",
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := decodeExactJSON([]byte(body))
			requireRetentionKind(t, err, FailureProtocol)
		})
	}
	value := retentionValue(t, []byte("{\"n\":18446744073709551615,\"s\":\"18446744073709551615\"}")).(map[string]any)
	if value["n"] != uint64(math.MaxUint64) || value["s"] != "18446744073709551615" {
		t.Fatal("types conflated")
	}
	if _, err := decodeExactJSON([]byte(strings.Repeat("[", 16) + strings.Repeat("]", 16))); err != nil {
		t.Fatal("legal depth", err)
	}
}

func TestRetentionInvalidRequests(t *testing.T) {
	cases := map[string]func(*RetentionGenerationsRequest){
		"limit-zero": func(r *RetentionGenerationsRequest) { r.Limit = 0 }, "limit-high": func(r *RetentionGenerationsRequest) { r.Limit = 257 },
		"work-zero": func(r *RetentionGenerationsRequest) { r.MaximumExamined = 0 }, "work-high": func(r *RetentionGenerationsRequest) { r.MaximumExamined = 4097 },
		"bytes-low": func(r *RetentionGenerationsRequest) { r.MaximumOutputBytes = 2047 }, "bytes-high": func(r *RetentionGenerationsRequest) { r.MaximumOutputBytes = 131073 },
		"deadline-zero": func(r *RetentionGenerationsRequest) { r.DeadlineMs = 0 }, "deadline-high": func(r *RetentionGenerationsRequest) { r.DeadlineMs = 30001 },
		"state": func(r *RetentionGenerationsRequest) { r.State = "BUILDING" }, "cursor-large": func(r *RetentionGenerationsRequest) { r.Continuation = strings.Repeat(" ", 513) },
		"cursor-shape": func(r *RetentionGenerationsRequest) { r.Continuation = "{}" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			request := DefaultRetentionGenerationsRequest()
			mutate(&request)
			_, err := RetentionGenerationsEndpoint(request)
			requireRetentionKind(t, err, FailureInvalidRequest)
		})
	}
	_, err := RetentionGenerationEndpoint(0, DefaultRetentionReadRequest())
	requireRetentionKind(t, err, FailureInvalidRequest)
	_, err = RetentionHealthEndpoint(RetentionReadRequest{DeadlineMs: 30001})
	requireRetentionKind(t, err, FailureInvalidRequest)
}

func TestRetentionMetadataClosedTypes(t *testing.T) {
	fixture := retentionFixture(t)
	cases := map[string]func(map[string]any){
		"unknown": func(m map[string]any) { m["extra"] = nil }, "missing": func(m map[string]any) { delete(m, "artifact_bytes") },
		"string-number": func(m map[string]any) { m["generation"] = "1" }, "bool-number": func(m map[string]any) { m["generation"] = true },
		"zero-generation": func(m map[string]any) { m["generation"] = uint64(0) }, "state": func(m map[string]any) { m["state"] = "unknown" },
		"nullable-string": func(m map[string]any) { m["artifact_bytes"] = "1" }, "flag-number": func(m map[string]any) { m["has_failure"] = uint64(0) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			item := retentionValue(t, fixture["metadata"]).(map[string]any)
			mutate(item)
			_, err := parseRetentionMetadata(item)
			requireRetentionKind(t, err, FailureProtocol)
		})
	}
	for _, field := range []string{"artifact_bytes", "activated_at", "retired_at", "reclaimed_at"} {
		item := retentionValue(t, fixture["metadata"]).(map[string]any)
		item[field] = uint64(math.MaxUint64)
		if _, err := parseRetentionMetadata(item); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRetentionCursorAndPageRejects(t *testing.T) {
	fixture := retentionFixture(t)
	request := DefaultRetentionGenerationsRequest()
	request.State = RetentionRetired
	base := retentionValue(t, fixture["empty_filtered_page"])
	first, err := parseRetentionPage(base, request)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string]func(map[string]any, map[string]any){
		"unknown": func(p, c map[string]any) { p["extra"] = nil }, "examined-string": func(p, c map[string]any) { p["examined"] = "1" },
		"zero-work-cursor": func(p, c map[string]any) { p["examined"] = uint64(0) }, "work-high": func(p, c map[string]any) { p["examined"] = uint64(257) },
		"rows-null": func(p, c map[string]any) { p["rows"] = nil }, "cursor-string": func(p, c map[string]any) { p["continuation"] = "{}" },
		"row-null":        func(p, c map[string]any) { p["rows"] = []any{nil} },
		"revision-string": func(p, c map[string]any) { p["revision"] = "1" },
		"after-behind-last": func(p, c map[string]any) {
			row := retentionValue(t, fixture["metadata"]).(map[string]any)
			row["state"] = "retired"
			row["generation"] = uint64(8)
			p["rows"] = []any{row}
		},
		"rows-over-limit": func(p, c map[string]any) {
			rows := make([]any, 65)
			for i := range rows {
				row := retentionValue(t, fixture["metadata"]).(map[string]any)
				row["state"] = "retired"
				row["generation"] = uint64(i + 1)
				rows[i] = row
			}
			p["rows"] = rows
			p["examined"] = uint64(65)
			p["continuation"] = nil
		},
		"examined-below-rows": func(p, c map[string]any) {
			rows := make([]any, 2)
			for i := range rows {
				row := retentionValue(t, fixture["metadata"]).(map[string]any)
				row["state"] = "retired"
				row["generation"] = uint64(i + 1)
				rows[i] = row
			}
			p["rows"] = rows
		},
		"cursor-version": func(p, c map[string]any) { c["version"] = uint64(2) }, "cursor-zero": func(p, c map[string]any) { c["after_generation"] = uint64(0) },
		"cursor-revision": func(p, c map[string]any) { c["revision"] = uint64(1) }, "cursor-filter": func(p, c map[string]any) { c["state"] = "active" },
		"epoch-short": func(p, c map[string]any) { c["catalog_epoch"] = []any{} }, "authentication-short": func(p, c map[string]any) { c["authentication"] = []any{} },
		"epoch-bool": func(p, c map[string]any) { c["catalog_epoch"].([]any)[0] = true }, "auth-high": func(p, c map[string]any) { c["authentication"].([]any)[0] = uint64(256) },
		"cursor-extra": func(p, c map[string]any) { c["extra"] = nil },
		"unordered": func(p, c map[string]any) {
			row := retentionValue(t, fixture["metadata"]).(map[string]any)
			row["generation"] = uint64(1)
			row["state"] = "retired"
			p["rows"] = []any{row, row}
			p["examined"] = uint64(2)
		},
		"wrong-row-filter": func(p, c map[string]any) { p["rows"] = []any{retentionValue(t, fixture["metadata"])} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := retentionValue(t, fixture["empty_filtered_page"]).(map[string]any)
			c := p["continuation"].(map[string]any)
			mutate(p, c)
			_, err := parseRetentionPage(p, request)
			requireRetentionKind(t, err, FailureProtocol)
		})
	}
	request.Continuation = *first.Continuation
	for _, name := range []string{"no-advance", "epoch-change", "terminal-revision"} {
		t.Run(name, func(t *testing.T) {
			p := retentionValue(t, fixture["empty_filtered_page"]).(map[string]any)
			c := p["continuation"].(map[string]any)
			if name == "epoch-change" {
				c["after_generation"] = uint64(8)
				c["catalog_epoch"].([]any)[0] = uint64(3)
			}
			if name == "terminal-revision" {
				p["continuation"] = nil
				p["revision"] = uint64(1)
			}
			_, err := parseRetentionPage(p, request)
			requireRetentionKind(t, err, FailureProtocol)
		})
	}
	request.State = RetentionActive
	_, err = RetentionGenerationsEndpoint(request)
	requireRetentionKind(t, err, FailureInvalidRequest)
}

type retentionCountingBody struct {
	io.Reader
	consumed int
	closed   bool
}

func (b *retentionCountingBody) Read(p []byte) (int, error) {
	n, e := b.Reader.Read(p)
	b.consumed += n
	return n, e
}
func (b *retentionCountingBody) Close() error { b.closed = true; return nil }
func retentionTestClient(t *testing.T, transport http.RoundTripper, cap int64) *Client {
	t.Helper()
	client, err := NewClient(Config{BaseURL: "https://example.invalid", BearerToken: "contract-token", Transport: transport, MaxResponseBytes: cap})
	if err != nil {
		t.Fatal(err)
	}
	return client
}
func TestRetentionTransportCapsAndReadOnly(t *testing.T) {
	for _, declared := range []bool{false, true} {
		t.Run(map[bool]string{false: "stream", true: "declared"}[declared], func(t *testing.T) {
			body := &retentionCountingBody{Reader: strings.NewReader(strings.Repeat("x", 10000))}
			client := retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
				length := int64(-1)
				if declared {
					length = 10000
				}
				return &http.Response{StatusCode: 200, ContentLength: length, Body: body, Header: http.Header{}}, nil
			}), 0)
			_, err := client.RetentionHealth(context.Background(), nil)
			requireRetentionKind(t, err, FailureResponseTooLarge)
			expected := 2049
			if declared {
				expected = 0
			}
			if body.consumed != expected || !body.closed {
				t.Fatalf("read %d closed=%v", body.consumed, body.closed)
			}
		})
	}
	body := &retentionCountingBody{Reader: strings.NewReader(strings.Repeat("x", 10000))}
	client := retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, ContentLength: -1, Body: body, Header: http.Header{}}, nil
	}), 64)
	_, err := client.RetentionHealth(context.Background(), nil)
	requireRetentionKind(t, err, FailureResponseTooLarge)
	if body.consumed != 65 || !body.closed {
		t.Fatal("configured cap not applied")
	}
	called := 0
	client = retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) { called++; return nil, errors.New("must not call") }), 0)
	endpoint, _ := RetentionHealthEndpoint(DefaultRetentionReadRequest())
	for _, options := range []RequestOptions{{IdempotencyKey: "invalid"}, {ApprovalBearerToken: "approval-token"}, {Timeout: time.Minute}} {
		_, err := client.RetentionHealthWithOptions(context.Background(), nil, options)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	_, err = client.Do(context.Background(), endpoint, map[string]any{}, RequestOptions{})
	requireRetentionKind(t, err, FailureInvalidRequest)
	if called != 0 {
		t.Fatal("invalid read sent")
	}
}

func TestRetentionClientTypedSnapshotAndCursorError(t *testing.T) {
	fixture := retentionFixture(t)
	request := DefaultRetentionGenerationsRequest()
	request.State = RetentionRetired
	calls := 0
	client := retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Header.Get("Authorization") != "Bearer contract-token" || (r.Body != nil && r.Body != http.NoBody) {
			t.Fatal("GET auth/body")
		}
		request.State = RetentionActive
		request.MaximumExamined = 0
		payload := fixture["empty_filtered_page"]
		status := 200
		switch calls {
		case 2:
			payload = fixture["metadata"]
		case 3:
			payload = fixture["health"]
		case 4:
			payload = fixture["cursor_error"]
			status = 409
		}
		h := http.Header{}
		h.Set(ProtocolVersionHeader, "1")
		h.Set("Content-Type", "application/json")
		return &http.Response{StatusCode: status, ContentLength: int64(len(payload)), Body: io.NopCloser(strings.NewReader(string(payload))), Header: h}, nil
	}), 0)
	page, err := client.RetentionGenerations(context.Background(), &request)
	if err != nil || page.Continuation == nil {
		t.Fatalf("snapshot %v", err)
	}
	metadata, err := client.RetentionGeneration(context.Background(), math.MaxUint64, nil)
	if err != nil || metadata.Generation != math.MaxUint64 {
		t.Fatal(err)
	}
	health, err := client.RetentionHealth(context.Background(), nil)
	if err != nil || health.CatalogRevision != math.MaxUint64 {
		t.Fatal(err)
	}
	_, err = client.RetentionHealth(context.Background(), nil)
	var api *APIError
	if !errors.As(err, &api) || api.Status != 409 || api.Retryable || api.Code != "RETENTION_CATALOG_CURSOR" || calls != 4 {
		t.Fatalf("cursor error %v", err)
	}
}

func TestRetentionDeadlineCancellationAndIdentity(t *testing.T) {
	client := retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) { <-r.Context().Done(); return nil, r.Context().Err() }), 0)
	_, err := client.RetentionHealthWithOptions(context.Background(), nil, RequestOptions{Timeout: time.Millisecond})
	requireRetentionKind(t, err, FailureTimeout)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = client.RetentionHealth(ctx, nil)
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	_, err = client.RetentionHealth(nil, nil)
	requireRetentionKind(t, err, FailureInvalidRequest)
	fixture := retentionFixture(t)
	client = retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		h := http.Header{}
		h.Set(ProtocolVersionHeader, "1")
		h.Set("Content-Type", "application/json")
		return &http.Response{StatusCode: 200, ContentLength: -1, Body: io.NopCloser(strings.NewReader(string(fixture["metadata"]))), Header: h}, nil
	}), 0)
	_, err = client.RetentionGeneration(context.Background(), 1, nil)
	requireRetentionKind(t, err, FailureProtocol)
}

type retentionDeadlineBody struct {
	context context.Context
	closed  bool
}

func (b *retentionDeadlineBody) Read(p []byte) (int, error) {
	<-b.context.Done()
	return 0, b.context.Err()
}
func (b *retentionDeadlineBody) Close() error { b.closed = true; return nil }
func TestRetentionBodyDeadlineClosesAndNeverRetries(t *testing.T) {
	var body *retentionDeadlineBody
	calls := 0
	client := retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		body = &retentionDeadlineBody{context: r.Context()}
		return &http.Response{StatusCode: 200, ContentLength: -1, Body: body, Header: http.Header{}}, nil
	}), 0)
	_, err := client.RetentionHealthWithOptions(context.Background(), nil, RequestOptions{Timeout: time.Millisecond})
	requireRetentionKind(t, err, FailureTimeout)
	if calls != 1 || body == nil || !body.closed {
		t.Fatal("deadline resources/retry")
	}
}
