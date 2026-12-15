package cogniviumdb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
)

type queryAuditTransport struct {
	response    []byte
	calls       int
	request     *http.Request
	onRoundTrip func()
}

func (transport *queryAuditTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	transport.calls++
	transport.request = request
	if transport.onRoundTrip != nil {
		transport.onRoundTrip()
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header: http.Header{
			ProtocolVersionHeader: []string{ProtocolVersion},
			"Content-Type":        []string{"application/json"},
		},
		Body: io.NopCloser(bytes.NewReader(transport.response)),
	}, nil
}

func queryAuditTestRequest() QueryAuditReadRequest {
	through := uint64(11)
	return QueryAuditReadRequest{ThroughSeq: &through, AfterSeq: 10, MaxRows: 2, MaxMaterializedBytes: 65536, DeadlineMs: 30000}
}

func queryAuditTestBody(t *testing.T) map[string]any {
	t.Helper()
	var digest [32]byte
	digest[0] = 1
	page := map[string]any{
		"execution_id": "0123456789abcdef0123456789abcdef", "page_ordinal": 0,
		"identity_digest": digest, "rule_stamp": map[string]any{"generation": 1, "digest": digest},
		"authorization_digest": digest, "plan_digest": digest, "snapshot_seq": 9,
		"request_digest": digest, "publication": "materialized_page", "row_count": 1, "result_digest": digest,
	}
	audit := map[string]any{
		"id": "query-audit:0123456789abcdef0123456789abcdef:0", "tenant_id": "tenant-a",
		"action": "query_page_prepared", "subject": "reader", "object_ids": []string{},
		"outcome": "committed", "timestamp": 100, "commit_seq": 11,
	}
	return map[string]any{"through_seq": 11, "entries": []any{map[string]any{"audit": audit, "page": page}}, "next_after_seq": 11}
}

func queryAuditEncode(t *testing.T, body map[string]any) []byte {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	return encoded
}

func queryAuditClient(t *testing.T, transport *queryAuditTransport) *Client {
	t.Helper()
	client, err := NewClient(Config{BaseURL: "https://db.example", BearerToken: "audit-test-token", Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func queryAuditRequireKind(t *testing.T, err error, kind FailureKind) {
	t.Helper()
	var failure *ClientError
	if !errors.As(err, &failure) || failure.Kind != kind {
		t.Fatalf("error kind = %v; want %s", err, kind)
	}
	if strings.Contains(err.Error(), "audit-test-token") {
		t.Fatal("credential leaked in error")
	}
}

func TestQueryAuditReadUsesBoundedAuthenticatedGet(t *testing.T) {
	transport := &queryAuditTransport{response: queryAuditEncode(t, queryAuditTestBody(t))}
	client := queryAuditClient(t, transport)
	request := queryAuditTestRequest()
	page, err := client.QueryAuditHistory(context.Background(), request, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	if page.ThroughSeq != 11 || page.NextAfterSeq == nil || *page.NextAfterSeq != 11 || len(page.Entries) != 1 || page.Entries[0].Page.RowCount != 1 {
		t.Fatalf("unexpected audit page: %#v", page)
	}
	endpoint, err := QueryAuditHistoryEndpoint(request)
	if err != nil {
		t.Fatal(err)
	}
	if transport.calls != 1 || transport.request.Method != http.MethodGet || transport.request.URL.RequestURI() != endpoint.pathAndQuery ||
		transport.request.Header.Get("Authorization") != "Bearer audit-test-token" ||
		transport.request.Header.Get("Idempotency-Key") != "" || transport.request.Header.Get("Content-Type") != "" {
		t.Fatalf("unexpected audit request: calls=%d request=%v", transport.calls, transport.request)
	}
	read, err := io.ReadAll(transport.request.Body)
	if err != nil || len(read) != 0 {
		t.Fatalf("GET body = %q, %v", read, err)
	}
	// A full final page may have a cursor; the next page can be empty at the same fixed head.
	transport.response = []byte(`{"through_seq":11,"entries":[],"next_after_seq":null}`)
	request.AfterSeq = 11
	empty, err := client.QueryAuditHistory(context.Background(), request, "tenant-a")
	if err != nil || len(empty.Entries) != 0 || empty.NextAfterSeq != nil {
		t.Fatalf("terminal page = %#v, %v", empty, err)
	}
}

func TestQueryAuditReadRejectsInvalidRequestsBeforeTransport(t *testing.T) {
	transport := &queryAuditTransport{response: queryAuditEncode(t, queryAuditTestBody(t))}
	client := queryAuditClient(t, transport)
	cases := []QueryAuditReadRequest{}
	for _, change := range []func(*QueryAuditReadRequest){
		func(r *QueryAuditReadRequest) { r.MaxRows = 0 },
		func(r *QueryAuditReadRequest) { r.MaxRows = 257 },
		func(r *QueryAuditReadRequest) { r.MaxMaterializedBytes = 0 },
		func(r *QueryAuditReadRequest) { r.MaxMaterializedBytes = 16*1024*1024 + 1 },
		func(r *QueryAuditReadRequest) { r.DeadlineMs = 0 },
		func(r *QueryAuditReadRequest) { r.DeadlineMs = 30001 },
		func(r *QueryAuditReadRequest) { r.AfterSeq = 12 },
	} {
		request := queryAuditTestRequest()
		change(&request)
		cases = append(cases, request)
	}
	for _, request := range cases {
		_, err := client.QueryAuditHistory(context.Background(), request, "tenant-a")
		queryAuditRequireKind(t, err, FailureInvalidRequest)
	}
	_, err := client.QueryAuditHistory(context.Background(), queryAuditTestRequest(), "")
	queryAuditRequireKind(t, err, FailureInvalidRequest)
	if transport.calls != 0 {
		t.Fatalf("invalid request used transport %d times", transport.calls)
	}
}

func TestQueryAuditReadRejectsForgedOrAmbiguousResponses(t *testing.T) {
	base := queryAuditTestBody(t)
	valid := queryAuditEncode(t, base)
	cases := map[string][]byte{
		"duplicate field":  []byte(strings.Replace(string(valid), `"through_seq":11`, `"through_seq":11,"through_seq":11`, 1)),
		"unknown field":    []byte(strings.Replace(string(valid), `"through_seq":11`, `"unknown":1,"through_seq":11`, 1)),
		"trailing data":    append(append([]byte{}, valid...), []byte(`{}`)...),
		"truncated JSON":   valid[:len(valid)-1],
		"floating integer": []byte(strings.Replace(string(valid), `"commit_seq":11`, `"commit_seq":11.0`, 1)),
		"overflow":         []byte(strings.Replace(string(valid), `"commit_seq":11`, `"commit_seq":18446744073709551616`, 1)),
	}
	mutate := func(name string, mutate func(map[string]any)) {
		body := queryAuditTestBody(t)
		mutate(body)
		cases[name] = queryAuditEncode(t, body)
	}
	entry := func(body map[string]any) map[string]any { return body["entries"].([]any)[0].(map[string]any) }
	mutate("wrong fixed head", func(body map[string]any) { body["through_seq"] = 12 })
	mutate("wrong tenant", func(body map[string]any) { entry(body)["audit"].(map[string]any)["tenant_id"] = "tenant-b" })
	mutate("wrong audit id", func(body map[string]any) { entry(body)["audit"].(map[string]any)["id"] = "forged" })
	mutate("unknown publication", func(body map[string]any) { entry(body)["page"].(map[string]any)["publication"] = "other" })
	mutate("wrong cursor", func(body map[string]any) { body["next_after_seq"] = 10 })
	mutate("nonempty hook", func(body map[string]any) { entry(body)["audit"].(map[string]any)["hook"] = map[string]any{} })
	mutate("bad digest", func(body map[string]any) { entry(body)["page"].(map[string]any)["result_digest"] = []int{1} })
	mutate("snapshot after commit", func(body map[string]any) { entry(body)["page"].(map[string]any)["snapshot_seq"] = 11 })
	mutate("duplicate identity", func(body map[string]any) {
		body["entries"] = append(body["entries"].([]any), entry(body))
	})
	for name, response := range cases {
		t.Run(name, func(t *testing.T) {
			transport := &queryAuditTransport{response: response}
			client := queryAuditClient(t, transport)
			_, err := client.QueryAuditHistory(context.Background(), queryAuditTestRequest(), "tenant-a")
			queryAuditRequireKind(t, err, FailureProtocol)
		})
	}
}

func TestQueryAuditReadRespectsTransportResponseCap(t *testing.T) {
	transport := &queryAuditTransport{response: queryAuditEncode(t, queryAuditTestBody(t))}
	client, err := NewClient(Config{
		BaseURL: "https://db.example", BearerToken: "audit-test-token",
		Transport: transport, MaxResponseBytes: 256,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.QueryAuditHistory(context.Background(), queryAuditTestRequest(), "tenant-a")
	queryAuditRequireKind(t, err, FailureResponseTooLarge)
}

func TestQueryAuditReadPreservesExactU64(t *testing.T) {
	through := uint64(math.MaxUint64)
	request := QueryAuditReadRequest{ThroughSeq: &through, AfterSeq: through - 1, MaxRows: 1, MaxMaterializedBytes: 65536, DeadlineMs: 30000}
	body := queryAuditTestBody(t)
	body["through_seq"] = through
	body["next_after_seq"] = through
	body["entries"].([]any)[0].(map[string]any)["audit"].(map[string]any)["commit_seq"] = through
	transport := &queryAuditTransport{response: queryAuditEncode(t, body)}
	page, err := queryAuditClient(t, transport).QueryAuditHistory(context.Background(), request, "tenant-a")
	if err != nil || page.Entries[0].Audit.CommitSeq != through || *page.NextAfterSeq != through {
		t.Fatalf("u64 lost precision: %#v, %v", page, err)
	}
}

func TestQueryAuditReadSnapshotsFixedHeadBeforeTransport(t *testing.T) {
	request := queryAuditTestRequest()
	transport := &queryAuditTransport{response: queryAuditEncode(t, queryAuditTestBody(t))}
	transport.onRoundTrip = func() { *request.ThroughSeq = 99 }
	page, err := queryAuditClient(t, transport).QueryAuditHistory(context.Background(), request, "tenant-a")
	if err != nil || page.ThroughSeq != 11 || *request.ThroughSeq != 99 {
		t.Fatalf("fixed head changed during transport: %#v, %v", page, err)
	}
}
