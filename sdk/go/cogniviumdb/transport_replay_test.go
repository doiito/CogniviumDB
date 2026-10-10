package cogniviumdb

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// A real reused HTTP connection, not a RoundTripper mock which bypasses retry policy.
func TestTransportDoesNotReplayCommittedBodyAfterDisconnect(t *testing.T) {
	var writes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.Method == "POST" && writes.Add(1) == 1 {
			connection, _, err := w.(http.Hijacker).Hijack()
			if err != nil {
				panic(err)
			}
			_ = connection.Close()
			return
		}
		w.Header().Set(ProtocolVersionHeader, "1")
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{}")
	}))
	defer server.Close()
	client, err := NewClient(Config{BaseURL: server.URL, BearerToken: "contract-token", AllowInsecureLoopback: true})
	if err != nil {
		t.Fatal(err)
	}
	defer client.CloseIdleConnections()
	seed, _ := GetResourceEndpoint("seed", nil)
	if _, err := client.Do(context.Background(), seed, nil, RequestOptions{}); err != nil {
		t.Fatal(err)
	}
	_, err = client.Do(context.Background(), IngestEndpoint(), map[string]int{"n": 1}, RequestOptions{IdempotencyKey: "same-key"})
	if err == nil || writes.Load() != 1 {
		t.Fatalf("uncertain body was replayed: writes=%d error=%v", writes.Load(), err)
	}
}
