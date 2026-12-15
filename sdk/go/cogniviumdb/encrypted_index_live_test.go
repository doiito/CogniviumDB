package cogniviumdb

import (
	"context"
	"os"
	"strings"
	"testing"
)

func TestEncryptedIndexLive(t *testing.T) {
	baseURL := os.Getenv("COGNIVIUM_ENCRYPTED_INDEX_E2E_BASE_URL")
	if baseURL == "" {
		t.Skip("COGNIVIUM_ENCRYPTED_INDEX_E2E_BASE_URL is not set")
	}
	client, err := NewClient(Config{
		BaseURL:               baseURL,
		BearerToken:           os.Getenv("COGNIVIUM_ENCRYPTED_INDEX_E2E_TOKEN"),
		AllowInsecureLoopback: strings.HasPrefix(baseURL, "http://"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	ctx := context.Background()
	var ready struct {
		Generation uint64 `json:"generation"`
		State      string `json:"state"`
	}
	if err := client.IndexGeneration(ctx, "claim-fulltext", 2, &ready); err != nil {
		t.Fatal(err)
	}
	if ready.Generation != 2 || ready.State != "ready" {
		t.Fatalf("generation 2 differs: %#v", ready)
	}
	var activated struct {
		Version    uint64 `json:"version"`
		CommitSeq  uint64 `json:"commit_seq"`
		Idempotent bool   `json:"idempotent_replay"`
	}
	request := map[string]any{"generation": uint64(2), "expected_active_generation": nil}
	if err := client.ActivateIndexGeneration(ctx, "claim-fulltext", "go-activate-2", request, &activated); err != nil {
		t.Fatal(err)
	}
	if activated.Version != 2 || activated.CommitSeq != 3 || activated.Idempotent {
		t.Fatalf("activation receipt differs: %#v", activated)
	}
	var active struct {
		Generation uint64 `json:"generation"`
		State      string `json:"state"`
	}
	if err := client.ActiveIndexGeneration(ctx, "claim-fulltext", &active); err != nil {
		t.Fatal(err)
	}
	if active.Generation != 2 || active.State != "active" {
		t.Fatalf("active generation differs: %#v", active)
	}
}
