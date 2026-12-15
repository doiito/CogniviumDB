package cogniviumdb

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
)

type schemaPageContract struct {
	ValidContext struct {
		Continuation       string `json:"continuation"`
		Limit              int    `json:"limit"`
		MaximumOutputBytes int    `json:"maximum_output_bytes"`
		DeadlineMs         uint64 `json:"deadline_ms"`
		PathAndQuery       string `json:"path_and_query"`
		Body               string `json:"body"`
	} `json:"valid_context"`
	InvalidResponses []struct {
		Body string `json:"body"`
	} `json:"invalid_responses"`
}

func loadSchemaPageContract(t *testing.T) schemaPageContract {
	t.Helper()
	data, err := os.ReadFile("../../contract/v1-schema-pages.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract schemaPageContract
	if err := json.Unmarshal(data, &contract); err != nil {
		t.Fatal(err)
	}
	return contract
}

type schemaPageTransport struct {
	body        string
	calls       int
	beforeReply func()
}

func (transport *schemaPageTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	transport.calls++
	if transport.beforeReply != nil {
		transport.beforeReply()
	}
	return &http.Response{
		StatusCode: 200,
		Header: http.Header{
			ProtocolVersionHeader: []string{ProtocolVersion},
			"Content-Type":        []string{"application/json"},
		},
		Body: io.NopCloser(strings.NewReader(transport.body)),
	}, nil
}

func schemaPageClient(t *testing.T, transport *schemaPageTransport) *Client {
	t.Helper()
	client, err := NewClient(Config{
		BaseURL:          "https://db.example",
		BearerToken:      "secret-token",
		Transport:        transport,
		MaxResponseBytes: MaxSchemaPageOutputBytes,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestSchemaPageSharedContractAndBounds(t *testing.T) {
	contract := loadSchemaPageContract(t)
	valid := contract.ValidContext
	request := SchemaPageRequest{
		Continuation: valid.Continuation, Limit: valid.Limit,
		MaximumOutputBytes: valid.MaximumOutputBytes, DeadlineMs: valid.DeadlineMs,
	}
	endpoint, err := SchemaPageEndpoint(SchemaCatalogContext, request)
	if err != nil || endpoint.pathAndQuery != valid.PathAndQuery || endpoint.maxResponseBytes != int64(valid.MaximumOutputBytes) {
		t.Fatalf("unexpected endpoint: %#v %v", endpoint, err)
	}
	transport := &schemaPageTransport{body: valid.Body}
	page, err := schemaPageClient(t, transport).ContextPage(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if page.Revision != ^uint64(0) || page.Rows[0]["future"].(map[string]any)["large"].(json.Number).String() != "9007199254740993" ||
		page.Rows[0]["future"].(map[string]any)["ratio"].(json.Number).String() != "1.25" {
		t.Fatalf("precision or unknown row field lost: %#v", page)
	}

	bad := []SchemaPageRequest{
		{Limit: 0, MaximumOutputBytes: 4096, DeadlineMs: 1},
		{Limit: 65, MaximumOutputBytes: 4096, DeadlineMs: 1},
		{Limit: 1, MaximumOutputBytes: 2047, DeadlineMs: 1},
		{Limit: 1, MaximumOutputBytes: 4096, DeadlineMs: 0},
		{Continuation: "bad=", Limit: 1, MaximumOutputBytes: 4096, DeadlineMs: 1},
	}
	before := transport.calls
	for _, invalid := range bad {
		if _, err := schemaPageClient(t, transport).ContextPage(context.Background(), invalid); err == nil {
			t.Fatal("invalid schema request accepted")
		}
	}
	if transport.calls != before {
		t.Fatal("invalid request reached transport")
	}
}

func TestSchemaPageInvalidResponsesAndFourKinds(t *testing.T) {
	contract := loadSchemaPageContract(t)
	for _, invalid := range contract.InvalidResponses {
		transport := &schemaPageTransport{body: invalid.Body}
		_, err := schemaPageClient(t, transport).ContextPage(context.Background(), DefaultSchemaPageRequest())
		if err == nil || err.(*ClientError).Kind != FailureProtocol {
			t.Fatalf("invalid response accepted: %q %v", invalid.Body, err)
		}
	}
	for kind, body := range map[SchemaCatalogKind]string{
		SchemaCatalogContext:       `{"rows":[{"content_hash":"a"}],"revision":1,"examined":1,"continuation":null}`,
		SchemaCatalogShapeSet:      `{"rows":[{"shape_set_id":"a","generation":1}],"revision":1,"examined":1,"continuation":null}`,
		SchemaCatalogOntology:      `{"rows":[{"ontology_id":"a","generation":1}],"revision":1,"examined":1,"continuation":null}`,
		SchemaCatalogProjectionSet: `{"rows":[{"projection_set_id":"a","generation":1}],"revision":1,"examined":1,"continuation":null}`,
	} {
		value, err := decodeSchemaJSON([]byte(body), len(body), 128, 16)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := parseSchemaPage(value, kind, DefaultSchemaPageRequest()); err != nil {
			t.Fatalf("%s: %v", kind, err)
		}
	}
}

func TestSchemaPageResponseCapIsAppliedBeforeDecode(t *testing.T) {
	request := DefaultSchemaPageRequest()
	request.MaximumOutputBytes = 2048
	transport := &schemaPageTransport{body: strings.Repeat(" ", 2049)}
	_, err := schemaPageClient(t, transport).ContextPage(context.Background(), request)
	if err == nil || err.(*ClientError).Kind != FailureResponseTooLarge {
		t.Fatalf("expected response limit, got %v", err)
	}
}
