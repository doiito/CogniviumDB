package cogniviumdb

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
)

func TestLiveServiceContract(t *testing.T) {
	baseURL := os.Getenv("COGNIVIUM_CLIENT_E2E_BASE_URL")
	if baseURL == "" {
		t.Skip("COGNIVIUM_CLIENT_E2E_BASE_URL is not set")
	}
	token := os.Getenv("COGNIVIUM_CLIENT_E2E_TOKEN")
	client, err := NewClient(Config{
		BaseURL:               baseURL,
		BearerToken:           token,
		AllowInsecureLoopback: strings.HasPrefix(baseURL, "http://"),
		ServerCAFile:          os.Getenv("COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE"),
		ClientCertificateFile: os.Getenv("COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE"),
		ClientPrivateKeyFile:  os.Getenv("COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE"),
		ServerName:            os.Getenv("COGNIVIUM_CLIENT_E2E_SERVER_NAME"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	ctx := context.Background()
	auditPage, err := client.QueryAuditHistory(ctx, QueryAuditReadRequest{
		AfterSeq: 0, MaxRows: 16, MaxMaterializedBytes: 65536, DeadlineMs: 30000,
	}, "tenant-client-e2e")
	if err != nil || len(auditPage.Entries) != 0 || auditPage.NextAfterSeq != nil {
		t.Fatalf("production daemon Query audit read = %#v, %v", auditPage, err)
	}
	resource := map[string]any{
		"id": "sdk-go-resource",
		"payload": map[string]any{
			"kind": "resource", "iri": "urn:sdk:go", "scope": "client-e2e",
		},
		"attributes": map[string]any{"language": "go"},
	}
	var first, replay map[string]any
	if err := client.UpsertResource(ctx, "sdk-go-resource-1", resource, &first); err != nil {
		t.Fatal(err)
	}
	if err := client.UpsertResource(ctx, "sdk-go-resource-1", resource, &replay); err != nil {
		t.Fatal(err)
	}
	if first["id"] != replay["id"] || first["commit_seq"] != replay["commit_seq"] {
		t.Fatalf("idempotent identity changed: first=%#v replay=%#v", first, replay)
	}
	if first["idempotent_replay"] != false || replay["idempotent_replay"] != true {
		t.Fatalf("idempotent replay marker mismatch: first=%#v replay=%#v", first, replay)
	}
	var stored map[string]any
	if err := client.GetResource(ctx, "sdk-go-resource", nil, &stored); err != nil {
		t.Fatal(err)
	}
	if stored["id"] != "sdk-go-resource" {
		t.Fatalf("resource read-back mismatch: %#v", stored)
	}

	memory := map[string]any{
		"id": "sdk-go-memory", "kind": "episodic", "agent_id": "sdk-go-agent",
		"content": map[string]any{"result": "ok"}, "source_digest": "sha256:12345678",
	}
	var memoryWrite map[string]any
	if err := client.UpsertMemory(ctx, "sdk-go-memory-1", memory, &memoryWrite); err != nil {
		t.Fatal(err)
	}
	feedbackRequest := map[string]any{
		"target":     map[string]any{"target_type": "memory", "memory_id": "sdk-go-memory", "version": 1},
		"actor_kind": "user", "signal": "helpful", "reason": "Go SDK live feedback",
	}
	var feedback map[string]any
	if err := client.RecordMemoryFeedback(ctx, "sdk-go-feedback-1", feedbackRequest, &feedback); err != nil {
		t.Fatal(err)
	}
	feedbackID := feedback["id"].(string)
	if reviewerToken := os.Getenv("COGNIVIUM_CLIENT_E2E_REVIEWER_TOKEN"); reviewerToken != "" {
		reviewer, err := NewClient(Config{
			BaseURL: baseURL, BearerToken: reviewerToken,
			AllowInsecureLoopback: strings.HasPrefix(baseURL, "http://"),
		})
		if err != nil {
			t.Fatal(err)
		}
		defer reviewer.CloseIdleConnections()
		var adjudication map[string]any
		if err := reviewer.AdjudicateMemoryFeedback(ctx, feedbackID, "sdk-go-feedback-adjudication-1", map[string]any{
			"disposition": "invalidated", "expected_revision": 0,
			"expected_revision_commit_seq": feedback["commit_seq"],
			"reason":                       "Go SDK independent review", "deadline_ms": 5000,
		}, &adjudication); err != nil {
			t.Fatal(err)
		}
		var current map[string]any
		if err := client.GetMemoryFeedbackAdjudication(ctx, feedbackID, &current); err != nil || current["adjudication_id"] != adjudication["id"] {
			t.Fatalf("feedback adjudication current = %#v, %v", current, err)
		}
		var history struct {
			Records []map[string]any `json:"records"`
		}
		if err := client.SearchMemoryFeedbackAdjudications(ctx, feedbackID, map[string]any{"limit": 1, "deadline_ms": 5000}, &history); err != nil || len(history.Records) != 1 || history.Records[0]["id"] != adjudication["id"] {
			t.Fatalf("feedback adjudication history = %#v, %v", history, err)
		}
	}
	var memories []map[string]any
	if err := client.ListMemories(ctx, "sdk-go-agent", &memories); err != nil {
		t.Fatal(err)
	}
	if len(memories) != 1 || memories[0]["id"] != "sdk-go-memory" {
		t.Fatalf("memory read-back mismatch: %#v", memories)
	}
	var searched struct {
		Records []map[string]any `json:"records"`
	}
	if err := client.SearchMemories(ctx, map[string]any{"agent_id": "sdk-go-agent"}, &searched); err != nil {
		t.Fatal(err)
	}
	if len(searched.Records) != 1 || searched.Records[0]["id"] != "sdk-go-memory" {
		t.Fatalf("memory search mismatch: %#v", searched.Records)
	}
	var events []map[string]any
	if err := client.Outbox(ctx, "sdk-go-consumer", nil, 100, &events); err != nil {
		t.Fatal(err)
	}
	if len(events) < 2 {
		t.Fatalf("expected resource and memory outbox events, got %#v", events)
	}
	var acknowledged map[string]any
	if err := client.AckOutbox(ctx, "sdk-go-outbox-1", map[string]any{
		"consumer": "sdk-go-consumer", "acknowledged_seq": memoryWrite["commit_seq"],
	}, &acknowledged); err != nil {
		t.Fatal(err)
	}

	unauthorized, err := NewClient(Config{
		BaseURL:               baseURL,
		BearerToken:           "wrong-token",
		AllowInsecureLoopback: strings.HasPrefix(baseURL, "http://"),
		ServerCAFile:          os.Getenv("COGNIVIUM_CLIENT_E2E_SERVER_CA_FILE"),
		ClientCertificateFile: os.Getenv("COGNIVIUM_CLIENT_E2E_CLIENT_CERTIFICATE_FILE"),
		ClientPrivateKeyFile:  os.Getenv("COGNIVIUM_CLIENT_E2E_CLIENT_PRIVATE_KEY_FILE"),
		ServerName:            os.Getenv("COGNIVIUM_CLIENT_E2E_SERVER_NAME"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer unauthorized.CloseIdleConnections()
	var query map[string]any
	err = unauthorized.Query(ctx, map[string]any{"cypher": "RETURN 1"}, &query)
	var apiError *APIError
	if !errors.As(err, &apiError) || apiError.Code != "UNAUTHORIZED" {
		t.Fatalf("authorization failure was not preserved: %#v", err)
	}
}

func TestLiveSignedQueryAudit(t *testing.T) {
	baseURL := os.Getenv("COGNIVIUM_GO_QUERY_AUDIT_BASE_URL")
	if baseURL == "" {
		t.Skip("COGNIVIUM_GO_QUERY_AUDIT_BASE_URL is not set")
	}
	newClient := func(token string) *Client {
		client, err := NewClient(Config{
			BaseURL: baseURL, BearerToken: token,
			AllowInsecureLoopback: strings.HasPrefix(baseURL, "http://"),
		})
		if err != nil {
			t.Fatal(err)
		}
		return client
	}
	auditor := newClient(os.Getenv("COGNIVIUM_GO_QUERY_AUDIT_TOKEN"))
	defer auditor.CloseIdleConnections()
	ctx := context.Background()
	request := QueryAuditReadRequest{AfterSeq: 0, MaxRows: 1, MaxMaterializedBytes: 65536, DeadlineMs: 30000}
	first, err := auditor.QueryAuditHistory(ctx, request, "tenant-a")
	if err != nil || len(first.Entries) != 1 || first.NextAfterSeq == nil || first.Entries[0].Page.RuleStamp.Generation != 1 {
		t.Fatalf("signed first page = %#v, %v", first, err)
	}
	request.ThroughSeq = &first.ThroughSeq
	request.AfterSeq = *first.NextAfterSeq
	second, err := auditor.QueryAuditHistory(ctx, request, "tenant-a")
	if err != nil || len(second.Entries) != 1 || second.NextAfterSeq == nil || second.Entries[0].Audit.CommitSeq <= first.Entries[0].Audit.CommitSeq ||
		second.Entries[0].Page.RuleStamp != first.Entries[0].Page.RuleStamp {
		t.Fatalf("signed second page = %#v, %v", second, err)
	}
	request.AfterSeq = *second.NextAfterSeq
	terminal, err := auditor.QueryAuditHistory(ctx, request, "tenant-a")
	if err != nil || len(terminal.Entries) != 0 || terminal.NextAfterSeq != nil {
		t.Fatalf("signed terminal page = %#v, %v", terminal, err)
	}
	foreign := newClient(os.Getenv("COGNIVIUM_GO_QUERY_AUDIT_FOREIGN_TOKEN"))
	defer foreign.CloseIdleConnections()
	foreignPage, err := foreign.QueryAuditHistory(ctx, QueryAuditReadRequest{MaxRows: 1, MaxMaterializedBytes: 65536, DeadlineMs: 30000}, "tenant-b")
	if err != nil || len(foreignPage.Entries) != 0 {
		t.Fatalf("foreign audit page = %#v, %v", foreignPage, err)
	}
	_, err = auditor.QueryAuditHistory(ctx, QueryAuditReadRequest{MaxRows: 1, MaxMaterializedBytes: 65536, DeadlineMs: 30000}, "tenant-b")
	var protocol *ClientError
	if !errors.As(err, &protocol) || protocol.Kind != FailureProtocol {
		t.Fatalf("tenant mismatch = %v", err)
	}
	reader := newClient(os.Getenv("COGNIVIUM_GO_QUERY_AUDIT_READER_TOKEN"))
	defer reader.CloseIdleConnections()
	_, err = reader.QueryAuditHistory(ctx, QueryAuditReadRequest{MaxRows: 1, MaxMaterializedBytes: 65536, DeadlineMs: 30000}, "tenant-a")
	var forbidden *APIError
	if !errors.As(err, &forbidden) || forbidden.Status != 403 {
		t.Fatalf("missing audit.read = %v", err)
	}
}
