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
