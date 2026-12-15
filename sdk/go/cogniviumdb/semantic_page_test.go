package cogniviumdb

import (
	"context"
	"encoding/json"
	"os"
	"testing"
)

type semanticPageContract struct {
	ValidDerived struct {
		DocumentID         string `json:"document_id"`
		SnapshotSeq        uint64 `json:"snapshot_seq"`
		Continuation       string `json:"continuation"`
		Limit              int    `json:"limit"`
		MaximumExamined    int    `json:"maximum_examined"`
		MaximumOutputBytes int    `json:"maximum_output_bytes"`
		DeadlineMs         uint64 `json:"deadline_ms"`
		PathAndQuery       string `json:"path_and_query"`
		Body               string `json:"body"`
	} `json:"valid_derived"`
	ValidProjection struct {
		ProjectionSetID    string `json:"projection_set_id"`
		Generation         uint64 `json:"generation"`
		Continuation       string `json:"continuation"`
		Limit              int    `json:"limit"`
		MaximumExamined    int    `json:"maximum_examined"`
		MaximumOutputBytes int    `json:"maximum_output_bytes"`
		DeadlineMs         uint64 `json:"deadline_ms"`
		PathAndQuery       string `json:"path_and_query"`
		Body               string `json:"body"`
	} `json:"valid_projection"`
	InvalidResponses []struct {
		Kind string `json:"kind"`
		Body string `json:"body"`
	} `json:"invalid_responses"`
}

func loadSemanticPageContract(t *testing.T) semanticPageContract {
	t.Helper()
	data, err := os.ReadFile("../../contract/v1-semantic-pages.json")
	if err != nil {
		t.Fatal(err)
	}
	var contract semanticPageContract
	if err := json.Unmarshal(data, &contract); err != nil {
		t.Fatal(err)
	}
	return contract
}

func derivedContractRequest(contract semanticPageContract) SemanticDerivedPageRequest {
	valid := contract.ValidDerived
	return SemanticDerivedPageRequest{
		SnapshotSeq: &valid.SnapshotSeq, Continuation: valid.Continuation, Limit: valid.Limit,
		MaximumExamined: valid.MaximumExamined, MaximumOutputBytes: valid.MaximumOutputBytes,
		DeadlineMs: valid.DeadlineMs,
	}
}

func projectionContractRequest(contract semanticPageContract) ProjectionRowsPageRequest {
	valid := contract.ValidProjection
	return ProjectionRowsPageRequest{
		Generation: &valid.Generation, Continuation: valid.Continuation, Limit: valid.Limit,
		MaximumExamined: valid.MaximumExamined, MaximumOutputBytes: valid.MaximumOutputBytes,
		DeadlineMs: valid.DeadlineMs,
	}
}

func TestSemanticPagesSharedContractPathsPrecisionAndBounds(t *testing.T) {
	contract := loadSemanticPageContract(t)
	derivedRequest := derivedContractRequest(contract)
	endpoint, err := SemanticDerivedPageEndpoint(contract.ValidDerived.DocumentID, derivedRequest)
	if err != nil || endpoint.pathAndQuery != contract.ValidDerived.PathAndQuery ||
		endpoint.maxResponseBytes != int64(derivedRequest.MaximumOutputBytes) {
		t.Fatalf("unexpected derived endpoint: %#v %v", endpoint, err)
	}
	transport := &schemaPageTransport{body: contract.ValidDerived.Body}
	page, err := schemaPageClient(t, transport).SemanticDerivedPage(
		context.Background(), contract.ValidDerived.DocumentID, derivedRequest)
	if err != nil {
		t.Fatal(err)
	}
	if page.SnapshotSeq != ^uint64(0) ||
		page.Rows[0]["statement"].(map[string]any)["future"].(map[string]any)["large"].(json.Number).String() != "9007199254740993" {
		t.Fatalf("derived precision lost: %#v", page)
	}

	projectionRequest := projectionContractRequest(contract)
	endpoint, err = ProjectionRowsPageEndpoint(contract.ValidProjection.ProjectionSetID, projectionRequest)
	if err != nil || endpoint.pathAndQuery != contract.ValidProjection.PathAndQuery {
		t.Fatalf("unexpected projection endpoint: %#v %v", endpoint, err)
	}
	transport = &schemaPageTransport{body: contract.ValidProjection.Body}
	projection, err := schemaPageClient(t, transport).ProjectionRowsPage(
		context.Background(), contract.ValidProjection.ProjectionSetID, projectionRequest)
	if err != nil {
		t.Fatal(err)
	}
	if projection.SnapshotSeq != ^uint64(0) || projection.Generation != ^uint64(0) {
		t.Fatalf("projection precision lost: %#v", projection)
	}
}

func TestSemanticPagesRejectLocallyAndAllSharedInvalidResponses(t *testing.T) {
	transport := &schemaPageTransport{body: `{}`}
	client := schemaPageClient(t, transport)
	for _, request := range []SemanticDerivedPageRequest{
		{Limit: 0, MaximumExamined: 1, MaximumOutputBytes: 4096, DeadlineMs: 1},
		{Limit: 1, MaximumExamined: 65537, MaximumOutputBytes: 4096, DeadlineMs: 1},
		{Continuation: "bad=", Limit: 1, MaximumExamined: 1, MaximumOutputBytes: 4096, DeadlineMs: 1},
	} {
		if _, err := client.SemanticDerivedPage(context.Background(), "document", request); err == nil {
			t.Fatal("invalid semantic page request accepted")
		}
	}
	zero := uint64(0)
	projection := DefaultProjectionRowsPageRequest()
	projection.Generation = &zero
	if _, err := client.ProjectionRowsPage(context.Background(), "projection", projection); err == nil {
		t.Fatal("zero generation accepted")
	}
	if transport.calls != 0 {
		t.Fatal("invalid request reached transport")
	}

	contract := loadSemanticPageContract(t)
	for _, invalid := range contract.InvalidResponses {
		transport := &schemaPageTransport{body: invalid.Body}
		client := schemaPageClient(t, transport)
		var err error
		if invalid.Kind == "derived" {
			_, err = client.SemanticDerivedPage(context.Background(),
				contract.ValidDerived.DocumentID, derivedContractRequest(contract))
		} else {
			_, err = client.ProjectionRowsPage(context.Background(),
				contract.ValidProjection.ProjectionSetID, projectionContractRequest(contract))
		}
		if err == nil || err.(*ClientError).Kind != FailureProtocol {
			t.Fatalf("invalid response accepted: %s %v", invalid.Body, err)
		}
	}
}

func TestSemanticPageSelectorIsSnapshottedBeforeTransport(t *testing.T) {
	contract := loadSemanticPageContract(t)
	selector := contract.ValidDerived.SnapshotSeq
	request := derivedContractRequest(contract)
	request.SnapshotSeq = &selector
	transport := &schemaPageTransport{
		body: contract.ValidDerived.Body,
		beforeReply: func() {
			selector = 1
		},
	}
	page, err := schemaPageClient(t, transport).SemanticDerivedPage(
		context.Background(), contract.ValidDerived.DocumentID, request)
	if err != nil || page.SnapshotSeq != ^uint64(0) || selector != 1 {
		t.Fatalf("request selector was not snapshotted: %#v %v", page, err)
	}
}
