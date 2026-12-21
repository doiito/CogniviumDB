package cogniviumdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type goldenContract struct {
	ProtocolVersion string `json:"protocol_version"`
	ResourcePath    struct {
		ID           string `json:"id"`
		SnapshotSeq  uint64 `json:"snapshot_seq"`
		PathAndQuery string `json:"path_and_query"`
	} `json:"resource_path"`
	OutboxPath struct {
		Consumer     string `json:"consumer"`
		AfterSeq     uint64 `json:"after_seq"`
		Limit        int    `json:"limit"`
		PathAndQuery string `json:"path_and_query"`
	} `json:"outbox_path"`
	MemoryTTLReapPath struct {
		Method              string `json:"method"`
		PathAndQuery        string `json:"path_and_query"`
		RequiresIdempotency bool   `json:"requires_idempotency"`
	} `json:"memory_ttl_reap_path"`
	ClaimBatchTransitionPath struct {
		Method              string `json:"method"`
		PathAndQuery        string `json:"path_and_query"`
		RequiresIdempotency bool   `json:"requires_idempotency"`
	} `json:"claim_batch_transition_path"`
	ContradictionOpenPath struct {
		Method              string `json:"method"`
		PathAndQuery        string `json:"path_and_query"`
		RequiresIdempotency bool   `json:"requires_idempotency"`
	} `json:"contradiction_open_path"`
	ArtifactRetentionReapPath struct {
		Method              string `json:"method"`
		PathAndQuery        string `json:"path_and_query"`
		RequiresIdempotency bool   `json:"requires_idempotency"`
	} `json:"artifact_retention_reap_path"`
	DeletionRecordPath struct {
		ID           string `json:"id"`
		PathAndQuery string `json:"path_and_query"`
	} `json:"deletion_record_path"`
	DeletionHoldPaths struct {
		ID               string `json:"id"`
		Establish        string `json:"establish"`
		Release          string `json:"release"`
		RequiresApproval bool   `json:"requires_approval"`
	} `json:"deletion_hold_paths"`
	ServerError struct {
		Status int             `json:"status"`
		Body   json.RawMessage `json:"body"`
	} `json:"server_error"`
}

func TestQueryPageEndpoint(t *testing.T) {
	endpoint := QueryPageEndpoint()
	if endpoint.method != http.MethodPost || endpoint.pathAndQuery != "/v1/query/pages" || endpoint.requiresIdempotency || endpoint.bodyPolicy != bodyRequired {
		t.Fatalf("unexpected query page endpoint: %#v", endpoint)
	}
}

func TestQuerySQLEndpoint(t *testing.T) {
	endpoint := QuerySQLEndpoint()
	if endpoint.method != http.MethodPost || endpoint.pathAndQuery != "/v1/query/sql" || endpoint.requiresIdempotency || endpoint.bodyPolicy != bodyRequired {
		t.Fatalf("unexpected SQL query endpoint: %#v", endpoint)
	}
}

func TestEncryptedIndexEndpoints(t *testing.T) {
	build := BuildIndexGenerationEndpoint()
	if build.method != http.MethodPost || build.pathAndQuery != "/v1/indexes/generations" || !build.requiresIdempotency || build.bodyPolicy != bodyRequired {
		t.Fatalf("unexpected index build endpoint: %#v", build)
	}
	active, err := ActiveIndexGenerationEndpoint("claim/fulltext")
	if err != nil || active.pathAndQuery != "/v1/indexes/claim%2Ffulltext/active-generation" || active.method != http.MethodGet || active.bodyPolicy != bodyForbidden {
		t.Fatalf("unexpected active index endpoint: %#v %v", active, err)
	}
	exact, err := IndexGenerationEndpoint("claim-fulltext", ^uint64(0))
	if err != nil || exact.pathAndQuery != "/v1/indexes/claim-fulltext/generations/18446744073709551615" {
		t.Fatalf("unexpected exact index endpoint: %#v %v", exact, err)
	}
	if _, err := IndexGenerationEndpoint("claim-fulltext", 0); err == nil {
		t.Fatal("zero index generation accepted")
	}
	if _, err := ActiveIndexGenerationEndpoint("bad\nindex"); err == nil {
		t.Fatal("control character in index ID accepted")
	}
	for name, resolve := range map[string]func(string) (Endpoint, error){
		"activate": ActivateIndexGenerationEndpoint,
		"rollback": RollbackIndexGenerationEndpoint,
		"reclaim":  ReclaimIndexGenerationsEndpoint,
	} {
		endpoint, err := resolve("claim-fulltext")
		if err != nil || endpoint.method != http.MethodPost || !endpoint.requiresIdempotency || endpoint.pathAndQuery != "/v1/indexes/claim-fulltext/"+name {
			t.Fatalf("unexpected %s endpoint: %#v %v", name, endpoint, err)
		}
	}
}

func loadGolden(t *testing.T) goldenContract {
	t.Helper()
	data, err := os.ReadFile("../../contract/v1-golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var golden goldenContract
	if err := json.Unmarshal(data, &golden); err != nil {
		t.Fatal(err)
	}
	return golden
}

func TestSharedBearerCredentialOracle(t *testing.T) {
	data, err := os.ReadFile("../../contract/v1-credentials.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract struct {
		SchemaVersion int `json:"schema_version"`
		Cases         []struct {
			Name   string `json:"name"`
			Value  string `json:"value"`
			Repeat int    `json:"repeat"`
			Valid  bool   `json:"valid"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(data, &contract); err != nil {
		t.Fatal(err)
	}
	if contract.SchemaVersion != 1 {
		t.Fatalf("credential schema version %d", contract.SchemaVersion)
	}
	for _, testCase := range contract.Cases {
		repeat := testCase.Repeat
		if repeat == 0 {
			repeat = 1
		}
		if actual := validBearerCredential(strings.Repeat(testCase.Value, repeat)); actual != testCase.Valid {
			t.Errorf("credential case %q: got %t, want %t", testCase.Name, actual, testCase.Valid)
		}
	}
}

func TestGoldenPathsAndConfiguration(t *testing.T) {
	golden := loadGolden(t)
	if golden.ProtocolVersion != ProtocolVersion {
		t.Fatalf("protocol version %q", golden.ProtocolVersion)
	}
	resource, err := GetResourceEndpoint(golden.ResourcePath.ID, &golden.ResourcePath.SnapshotSeq)
	if err != nil || resource.pathAndQuery != golden.ResourcePath.PathAndQuery {
		t.Fatalf("resource endpoint: %#v %v", resource, err)
	}
	outbox, err := OutboxEndpoint(golden.OutboxPath.Consumer, &golden.OutboxPath.AfterSeq, golden.OutboxPath.Limit)
	if err != nil || outbox.pathAndQuery != golden.OutboxPath.PathAndQuery {
		t.Fatalf("outbox endpoint: %#v %v", outbox, err)
	}
	if endpoint := SearchMemoriesEndpoint(); endpoint.method != http.MethodPost || endpoint.pathAndQuery != "/v1/memories/search" || endpoint.requiresIdempotency {
		t.Fatalf("memory search endpoint: %#v", endpoint)
	}
	if endpoint := RecordMemoryFeedbackEndpoint(); endpoint.method != http.MethodPost || endpoint.pathAndQuery != "/v1/memory-feedback" || !endpoint.requiresIdempotency || endpoint.bodyPolicy != bodyRequired {
		t.Fatalf("memory feedback write endpoint: %#v", endpoint)
	}
	if endpoint := RecordReviewedMemoryFeedbackEndpoint(); endpoint.pathAndQuery != "/v1/memory-feedback/reviewed" || !endpoint.requiresIdempotency {
		t.Fatalf("reviewed memory feedback endpoint: %#v", endpoint)
	}
	if endpoint := SearchMemoryFeedbackEndpoint(); endpoint.pathAndQuery != "/v1/memory-feedback/search" || endpoint.requiresIdempotency {
		t.Fatalf("memory feedback search endpoint: %#v", endpoint)
	}
	feedback, err := GetMemoryFeedbackEndpoint("feedback/a?b")
	if err != nil || feedback.method != http.MethodGet || feedback.pathAndQuery != "/v1/memory-feedback/feedback%2Fa%3Fb" || feedback.bodyPolicy != bodyForbidden {
		t.Fatalf("memory feedback point endpoint: %#v %v", feedback, err)
	}
	adjudicate, err := AdjudicateMemoryFeedbackEndpoint("feedback/a?b")
	if err != nil || adjudicate.method != http.MethodPost || adjudicate.pathAndQuery != "/v1/memory-feedback/feedback%2Fa%3Fb/adjudications" || !adjudicate.requiresIdempotency || adjudicate.bodyPolicy != bodyRequired {
		t.Fatalf("memory feedback adjudication endpoint: %#v %v", adjudicate, err)
	}
	current, err := GetMemoryFeedbackAdjudicationEndpoint("feedback/a?b")
	if err != nil || current.method != http.MethodGet || current.pathAndQuery != "/v1/memory-feedback/feedback%2Fa%3Fb/adjudication" || current.requiresIdempotency || current.bodyPolicy != bodyForbidden {
		t.Fatalf("memory feedback adjudication current endpoint: %#v %v", current, err)
	}
	history, err := SearchMemoryFeedbackAdjudicationsEndpoint("feedback/a?b")
	if err != nil || history.method != http.MethodPost || history.pathAndQuery != "/v1/memory-feedback/feedback%2Fa%3Fb/adjudications/search" || history.requiresIdempotency || history.bodyPolicy != bodyRequired {
		t.Fatalf("memory feedback adjudication history endpoint: %#v %v", history, err)
	}
	if endpoint := ConsolidateMemoryEndpoint(); endpoint.pathAndQuery != "/v1/memory-consolidations" || !endpoint.requiresIdempotency {
		t.Fatalf("memory consolidation endpoint: %#v", endpoint)
	}
	consolidation, err := GetMemoryConsolidationEndpoint("proof/a?b")
	if err != nil || consolidation.pathAndQuery != "/v1/memory-consolidations/proof%2Fa%3Fb" || consolidation.bodyPolicy != bodyForbidden {
		t.Fatalf("memory consolidation point endpoint: %#v %v", consolidation, err)
	}
	if endpoint := ReapExpiredMemoriesEndpoint(); endpoint.method != golden.MemoryTTLReapPath.Method || endpoint.pathAndQuery != golden.MemoryTTLReapPath.PathAndQuery || endpoint.requiresIdempotency != golden.MemoryTTLReapPath.RequiresIdempotency {
		t.Fatalf("memory TTL reaper endpoint: %#v", endpoint)
	}
	if endpoint := ReapRetainedArtifactsEndpoint(); endpoint.method != golden.ArtifactRetentionReapPath.Method || endpoint.pathAndQuery != golden.ArtifactRetentionReapPath.PathAndQuery || endpoint.requiresIdempotency != golden.ArtifactRetentionReapPath.RequiresIdempotency {
		t.Fatalf("Artifact retention reaper endpoint: %#v", endpoint)
	}
	if endpoint := BatchTransitionClaimsEndpoint(); endpoint.method != golden.ClaimBatchTransitionPath.Method || endpoint.pathAndQuery != golden.ClaimBatchTransitionPath.PathAndQuery || endpoint.requiresIdempotency != golden.ClaimBatchTransitionPath.RequiresIdempotency {
		t.Fatalf("claim batch transition endpoint mismatch: %+v", endpoint)
	}
	if endpoint := OpenContradictionEndpoint(); endpoint.method != golden.ContradictionOpenPath.Method || endpoint.pathAndQuery != golden.ContradictionOpenPath.PathAndQuery || endpoint.requiresIdempotency != golden.ContradictionOpenPath.RequiresIdempotency {
		t.Fatalf("contradiction open endpoint mismatch: %+v", endpoint)
	}
	resolution, err := ResolveContradictionEndpoint("contradiction:a/b?x")
	if err != nil || resolution.pathAndQuery != "/v1/knowledge/contradictions/contradiction:a%2Fb%3Fx/resolutions" || !resolution.requiresIdempotency {
		t.Fatalf("contradiction resolution endpoint: %#v %v", resolution, err)
	}
	lookup, err := GetContradictionEndpoint("contradiction:a/b", &golden.ResourcePath.SnapshotSeq)
	if err != nil || lookup.pathAndQuery != "/v1/knowledge/contradictions/contradiction:a%2Fb?snapshot_seq=7" {
		t.Fatalf("contradiction lookup endpoint: %#v %v", lookup, err)
	}
	page, err := ContradictionsForClaimEndpoint("claim:a/b", true, "system:cursor/a", 256)
	if err != nil || page.pathAndQuery != "/v1/knowledge/contradictions?claim_id=claim:a%2Fb&include_resolved=true&max_rows=256&after=system:cursor%2Fa" {
		t.Fatalf("contradiction page endpoint: %#v %v", page, err)
	}
	if _, err := ContradictionsForClaimEndpoint("claim:a", false, "", 0); err == nil {
		t.Fatal("zero contradiction page bound accepted")
	}
	if _, err := ContradictionsForClaimEndpoint("claim:a", false, "", 257); err == nil {
		t.Fatal("oversized contradiction page bound accepted")
	}
	deletion, err := GetDeletionRecordEndpoint(golden.DeletionRecordPath.ID)
	if err != nil || deletion.pathAndQuery != golden.DeletionRecordPath.PathAndQuery || deletion.method != http.MethodGet {
		t.Fatalf("deletion record endpoint: %#v %v", deletion, err)
	}
	establish, err := EstablishDeletionHoldEndpoint(golden.DeletionHoldPaths.ID)
	if err != nil || establish.pathAndQuery != golden.DeletionHoldPaths.Establish || establish.requiresApproval != golden.DeletionHoldPaths.RequiresApproval {
		t.Fatalf("deletion hold establish endpoint: %#v %v", establish, err)
	}
	release, err := ReleaseDeletionHoldEndpoint(golden.DeletionHoldPaths.ID)
	if err != nil || release.pathAndQuery != golden.DeletionHoldPaths.Release || !release.requiresApproval {
		t.Fatalf("deletion hold release endpoint: %#v %v", release, err)
	}
	if _, err := NewClient(Config{BaseURL: "http://example.com", BearerToken: "secret-token", AllowInsecureLoopback: true}); err == nil {
		t.Fatal("non-loopback HTTP accepted")
	}
	if _, err := NewClient(Config{BaseURL: "https://db.example?", BearerToken: "secret-token"}); err == nil {
		t.Fatal("base URL with an empty query marker accepted")
	}
	client, err := NewClient(Config{BaseURL: "https://db.example", BearerToken: "secret-token"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(client.String(), "secret-token") {
		t.Fatal("token leaked from String")
	}
}

func TestReapExpiredMemoriesSendsIdempotencyKey(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/v1/memories/maintenance/reap-expired" {
			t.Errorf("unexpected request target: %s %s", request.Method, request.URL.Path)
		}
		if request.Header.Get("Idempotency-Key") != "ttl-batch-7" {
			t.Errorf("missing memory TTL idempotency key")
		}
		writer.Header().Set(ProtocolVersionHeader, ProtocolVersion)
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{"commit_seq":7,"reaped":2}`))
	}))
	defer server.Close()
	client, err := NewClient(Config{
		BaseURL:               server.URL,
		BearerToken:           "secret-token",
		AllowInsecureLoopback: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	var response map[string]any
	if err := client.ReapExpiredMemories(
		context.Background(),
		"ttl-batch-7",
		map[string]any{"cutoff": 123, "max_items": 2, "deadline_ms": 1000},
		&response,
	); err != nil {
		t.Fatal(err)
	}
	if response["commit_seq"] != float64(7) || response["reaped"] != float64(2) {
		t.Fatalf("unexpected memory TTL response: %#v", response)
	}
	if err := client.ReapExpiredMemories(
		context.Background(), "", map[string]any{"max_items": 1}, &response,
	); err == nil {
		t.Fatal("empty memory TTL idempotency key was accepted")
	}
}

func TestRequestOptionsStringRedactsApprovalToken(t *testing.T) {
	options := RequestOptions{ApprovalBearerToken: "approval-secret-token"}
	for _, rendered := range []string{fmt.Sprint(options), fmt.Sprintf("%+v", options), fmt.Sprintf("%#v", options)} {
		if strings.Contains(rendered, "approval-secret-token") || !strings.Contains(rendered, "[REDACTED]") {
			t.Fatalf("approval credential was not redacted: %s", rendered)
		}
	}
}

func TestRequestContractErrorAndBounds(t *testing.T) {
	golden := loadGolden(t)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get(ProtocolVersionHeader) != ProtocolVersion || request.Header.Get("Authorization") != "Bearer secret-token" {
			t.Error("protocol or auth header mismatch")
		}
		writer.Header().Set(ProtocolVersionHeader, ProtocolVersion)
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(golden.ServerError.Status)
		_, _ = writer.Write(golden.ServerError.Body)
	}))
	defer server.Close()
	client, err := NewClient(Config{BaseURL: server.URL, BearerToken: "secret-token", AllowInsecureLoopback: true, MaxRequestBytes: 32, MaxResponseBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Do(context.Background(), QueryEndpoint(), map[string]string{"cypher": "RETURN 1"}, RequestOptions{})
	var apiError *APIError
	if !errors.As(err, &apiError) || apiError.Code != "STORAGE_BACKPRESSURE" || !apiError.Retryable || apiError.Details["class"] != "interactive" {
		t.Fatalf("unexpected API error: %#v", err)
	}
	if !strings.Contains(string(apiError.RawBody), "future_field") {
		t.Fatal("unknown error field was not retained")
	}
	_, err = client.Do(context.Background(), QueryEndpoint(), map[string]string{"cypher": strings.Repeat("x", 64)}, RequestOptions{})
	var clientError *ClientError
	if !errors.As(err, &clientError) || clientError.Kind != FailureRequestTooLarge {
		t.Fatalf("expected request limit, got %#v", err)
	}
	resource, _ := GetResourceEndpoint("id", nil)
	_, err = client.Do(context.Background(), resource, map[string]string{}, RequestOptions{})
	if !errors.As(err, &clientError) || clientError.Kind != FailureInvalidRequest {
		t.Fatalf("expected body policy, got %#v", err)
	}
}

func TestSQLFixedSnapshotContract(t *testing.T) {
	data, err := os.ReadFile("../../contract/v1-sql.json")
	if err != nil {
		t.Fatal(err)
	}
	var sample struct {
		HTTP              struct{ Method, Path string }
		Request, Response map[string]any
	}
	if err := json.Unmarshal(data, &sample); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(sample.Response)
	if err != nil {
		t.Fatal(err)
	}
	var calls atomic.Int32
	transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		calls.Add(1)
		defer request.Body.Close()
		if request.Method != sample.HTTP.Method || request.URL.RequestURI() != sample.HTTP.Path || request.Header.Values("Idempotency-Key") != nil {
			t.Error("unexpected SQL method, path or idempotency header")
		}
		var sent map[string]any
		if err := json.NewDecoder(request.Body).Decode(&sent); err != nil || !reflect.DeepEqual(sent, sample.Request) {
			t.Errorf("SQL request did not preserve the fixed snapshot and budgets: %v", err)
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				ProtocolVersionHeader: []string{ProtocolVersion},
				"Content-Type":        []string{"application/json"},
			},
			Body: io.NopCloser(strings.NewReader(string(body))),
		}, nil
	})
	client, err := NewClient(Config{BaseURL: "https://db.example", BearerToken: "reader-key", Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	var result map[string]any
	if err := client.QuerySQL(context.Background(), sample.Request, &result); err != nil || calls.Load() != 1 || !reflect.DeepEqual(result, sample.Response) {
		t.Fatalf("unexpected SQL result or call count: %v", err)
	}
}

func TestDeletionApprovalHeaderAndOptionBoundary(t *testing.T) {
	maximum := strings.Repeat("a", maximumBearerBytes)
	var calls atomic.Int32
	transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
		calls.Add(1)
		if request.Header.Get("Authorization") != "Bearer "+maximum || request.Header.Get("X-Cognivium-Approval-Authorization") != "Bearer "+maximum {
			t.Error("deletion governance credentials mismatch")
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				ProtocolVersionHeader: []string{ProtocolVersion},
				"Content-Type":        []string{"application/json"},
			},
			Body: io.NopCloser(strings.NewReader(`{}`)),
		}, nil
	})
	client, err := NewClient(Config{BaseURL: "https://db.example", BearerToken: maximum, Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, _ := EstablishDeletionHoldEndpoint("deletion:1:abc")
	_, err = client.Do(context.Background(), endpoint, map[string]any{"reason": "secret"}, RequestOptions{ApprovalBearerToken: maximum})
	if err != nil || calls.Load() != 1 {
		t.Fatalf("approval request failed: %v", err)
	}
	_, err = client.Do(context.Background(), QueryEndpoint(), map[string]string{"cypher": "RETURN 1"}, RequestOptions{ApprovalBearerToken: "approval-token"})
	var clientError *ClientError
	if !errors.As(err, &clientError) || clientError.Kind != FailureInvalidRequest {
		t.Fatalf("approval token accepted by ordinary endpoint: %#v", err)
	}
	_, err = client.Do(context.Background(), endpoint, map[string]any{"reason": "secret"}, RequestOptions{ApprovalBearerToken: "approval=token"})
	if !errors.As(err, &clientError) || clientError.Kind != FailureInvalidRequest || calls.Load() != 1 {
		t.Fatalf("invalid approval token reached transport: %#v", err)
	}
}

func TestTimeoutAndRedirectNeverRetryOrLeakToken(t *testing.T) {
	var slowCalls atomic.Int32
	slow := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		slowCalls.Add(1)
		time.Sleep(100 * time.Millisecond)
		writer.Header().Set(ProtocolVersionHeader, ProtocolVersion)
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte("{}"))
	}))
	defer slow.Close()
	client, err := NewClient(Config{BaseURL: slow.URL, BearerToken: "secret-token", AllowInsecureLoopback: true, RequestTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Do(context.Background(), QueryEndpoint(), map[string]string{"cypher": "RETURN 1"}, RequestOptions{Timeout: 10 * time.Millisecond})
	var clientError *ClientError
	if !errors.As(err, &clientError) || clientError.Kind != FailureTimeout {
		t.Fatalf("expected timeout, got %#v", err)
	}
	time.Sleep(120 * time.Millisecond)
	if slowCalls.Load() != 1 {
		t.Fatalf("request retried %d times", slowCalls.Load())
	}

	var destinationCalls atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		destinationCalls.Add(1)
		if request.Header.Get("Authorization") != "" {
			t.Error("authorization leaked across redirect")
		}
	}))
	defer destination.Close()
	redirect := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Location", destination.URL)
		writer.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer redirect.Close()
	redirectClient, err := NewClient(Config{BaseURL: redirect.URL, BearerToken: "secret-token", AllowInsecureLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = redirectClient.Do(context.Background(), QueryEndpoint(), map[string]string{"cypher": "RETURN 1"}, RequestOptions{})
	if destinationCalls.Load() != 0 {
		t.Fatal("redirect was followed")
	}
}

func TestResponseLimitAndMissingVersionFailClosed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		if request.URL.Query().Get("large") == "true" {
			writer.Header().Set(ProtocolVersionHeader, ProtocolVersion)
			_, _ = writer.Write([]byte(strings.Repeat("x", 65)))
			return
		}
		_, _ = writer.Write([]byte("{}"))
	}))
	defer server.Close()
	client, err := NewClient(Config{BaseURL: server.URL, BearerToken: "secret-token", AllowInsecureLoopback: true, MaxResponseBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Do(context.Background(), QueryEndpoint(), map[string]string{}, RequestOptions{})
	var clientError *ClientError
	if !errors.As(err, &clientError) || clientError.Kind != FailureProtocol {
		t.Fatalf("expected protocol error, got %#v", err)
	}
	large := QueryEndpoint()
	large.pathAndQuery += "?large=true"
	_, err = client.Do(context.Background(), large, map[string]string{}, RequestOptions{})
	if !errors.As(err, &clientError) || clientError.Kind != FailureResponseTooLarge {
		t.Fatalf("expected response limit, got %#v", err)
	}
}

func TestMalformedErrorAndInvalidUTF8FailClosed(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set(ProtocolVersionHeader, ProtocolVersion)
		writer.Header().Set("Content-Type", "application/json")
		if request.Header.Get("X-Test-Invalid-UTF8") == "true" {
			_, _ = writer.Write([]byte{0xff})
			return
		}
		writer.WriteHeader(http.StatusInternalServerError)
		_, _ = writer.Write([]byte(`{"code":"BROKEN","message":"broken","trace_id":"trace"}`))
	}))
	defer server.Close()
	client, err := NewClient(Config{BaseURL: server.URL, BearerToken: "secret-token", AllowInsecureLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.Do(context.Background(), QueryEndpoint(), map[string]string{}, RequestOptions{})
	var clientError *ClientError
	if !errors.As(err, &clientError) || clientError.Kind != FailureProtocol {
		t.Fatalf("malformed error envelope accepted: %#v", err)
	}

	client.http.Transport = roundTripFunc(func(request *http.Request) (*http.Response, error) {
		request.Header.Set("X-Test-Invalid-UTF8", "true")
		return http.DefaultTransport.RoundTrip(request)
	})
	var destination map[string]any
	err = client.Query(context.Background(), map[string]string{}, &destination)
	if !errors.As(err, &clientError) || clientError.Kind != FailureProtocol {
		t.Fatalf("invalid UTF-8 accepted: %#v", err)
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (function roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return function(request)
}
