package cogniviumdb

import (
	"context"
	"net/http"
	"strconv"
	"unicode/utf8"
)

const (
	MaxSemanticPageRows              = 64
	MaxSemanticPageExamined          = 65_536
	MaxSemanticPageContinuationBytes = 256
	MaxSemanticPageOutputBytes       = 16 * 1024 * 1024
)

type SemanticDerivedPageRequest struct {
	SnapshotSeq        *uint64
	Continuation       string
	Limit              int
	MaximumExamined    int
	MaximumOutputBytes int
	DeadlineMs         uint64
}

func DefaultSemanticDerivedPageRequest() SemanticDerivedPageRequest {
	return SemanticDerivedPageRequest{
		Limit: 16, MaximumExamined: 4096, MaximumOutputBytes: 4 * 1024 * 1024, DeadlineMs: 1000,
	}
}

type ProjectionRowsPageRequest struct {
	Generation         *uint64
	Continuation       string
	Limit              int
	MaximumExamined    int
	MaximumOutputBytes int
	DeadlineMs         uint64
}

func DefaultProjectionRowsPageRequest() ProjectionRowsPageRequest {
	return ProjectionRowsPageRequest{
		Limit: 16, MaximumExamined: 4096, MaximumOutputBytes: 4 * 1024 * 1024, DeadlineMs: 1000,
	}
}

type SemanticDerivedPage struct {
	Rows         []map[string]any
	SnapshotSeq  uint64
	Examined     int
	Continuation string
}

type ProjectionRowsPage struct {
	Rows         []map[string]any
	SnapshotSeq  uint64
	Generation   uint64
	Examined     int
	Continuation string
}

func SemanticDerivedPageEndpoint(documentID string, request SemanticDerivedPageRequest) (Endpoint, error) {
	if err := request.validate(); err != nil {
		return Endpoint{}, err
	}
	segment, err := semanticPageResource(documentID)
	if err != nil {
		return Endpoint{}, err
	}
	path := "/v1/semantic/documents/" + segment + "/derived/pages?"
	if request.SnapshotSeq != nil {
		path += "snapshot_seq=" + strconv.FormatUint(*request.SnapshotSeq, 10) + "&"
	}
	path += semanticPageQuery(request.Limit, request.MaximumExamined,
		request.MaximumOutputBytes, request.DeadlineMs, request.Continuation)
	endpoint := fixed(http.MethodGet, path, false, bodyForbidden)
	endpoint.maxResponseBytes = int64(request.MaximumOutputBytes)
	return endpoint, nil
}

func ProjectionRowsPageEndpoint(projectionSetID string, request ProjectionRowsPageRequest) (Endpoint, error) {
	if err := request.validate(); err != nil {
		return Endpoint{}, err
	}
	segment, err := semanticPageResource(projectionSetID)
	if err != nil {
		return Endpoint{}, err
	}
	path := "/v1/projections/" + segment + "/rows/pages?"
	if request.Generation != nil {
		path += "generation=" + strconv.FormatUint(*request.Generation, 10) + "&"
	}
	path += semanticPageQuery(request.Limit, request.MaximumExamined,
		request.MaximumOutputBytes, request.DeadlineMs, request.Continuation)
	endpoint := fixed(http.MethodGet, path, false, bodyForbidden)
	endpoint.maxResponseBytes = int64(request.MaximumOutputBytes)
	return endpoint, nil
}

func (client *Client) SemanticDerivedPage(ctx context.Context, documentID string,
	request SemanticDerivedPageRequest) (*SemanticDerivedPage, error) {
	request = snapshotSemanticDerivedPageRequest(request)
	endpoint, err := SemanticDerivedPageEndpoint(documentID, request)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(ctx, endpoint, nil, RequestOptions{})
	if err != nil {
		return nil, err
	}
	value, err := decodeSchemaJSON(response.Body, request.MaximumOutputBytes,
		request.MaximumOutputBytes, 128)
	if err != nil {
		return nil, semanticPageProtocol()
	}
	page, err := parseSemanticDerivedPage(value, documentID, request)
	if err != nil {
		return nil, err
	}
	return &page, nil
}

func (client *Client) ProjectionRowsPage(ctx context.Context, projectionSetID string,
	request ProjectionRowsPageRequest) (*ProjectionRowsPage, error) {
	request = snapshotProjectionRowsPageRequest(request)
	endpoint, err := ProjectionRowsPageEndpoint(projectionSetID, request)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(ctx, endpoint, nil, RequestOptions{})
	if err != nil {
		return nil, err
	}
	value, err := decodeSchemaJSON(response.Body, request.MaximumOutputBytes,
		request.MaximumOutputBytes, 128)
	if err != nil {
		return nil, semanticPageProtocol()
	}
	page, err := parseProjectionRowsPage(value, projectionSetID, request)
	if err != nil {
		return nil, err
	}
	return &page, nil
}

func snapshotSemanticDerivedPageRequest(request SemanticDerivedPageRequest) SemanticDerivedPageRequest {
	if request.SnapshotSeq != nil {
		value := *request.SnapshotSeq
		request.SnapshotSeq = &value
	}
	return request
}

func snapshotProjectionRowsPageRequest(request ProjectionRowsPageRequest) ProjectionRowsPageRequest {
	if request.Generation != nil {
		value := *request.Generation
		request.Generation = &value
	}
	return request
}

func (request SemanticDerivedPageRequest) validate() error {
	return validateSemanticPageRequest(request.Continuation, request.Limit,
		request.MaximumExamined, request.MaximumOutputBytes, request.DeadlineMs)
}

func (request ProjectionRowsPageRequest) validate() error {
	if request.Generation != nil && *request.Generation == 0 {
		return semanticPageInvalid()
	}
	return validateSemanticPageRequest(request.Continuation, request.Limit,
		request.MaximumExamined, request.MaximumOutputBytes, request.DeadlineMs)
}

func validateSemanticPageRequest(continuation string, limit, maximumExamined,
	maximumOutputBytes int, deadlineMs uint64) error {
	if limit < 1 || limit > MaxSemanticPageRows || maximumExamined < 1 ||
		maximumExamined > MaxSemanticPageExamined || maximumOutputBytes < 2*1024 ||
		maximumOutputBytes > MaxSemanticPageOutputBytes || deadlineMs < 1 || deadlineMs > 30000 ||
		continuation != "" && !validSemanticContinuation(continuation) {
		return semanticPageInvalid()
	}
	return nil
}

func semanticPageResource(value string) (string, error) {
	if len(value) < 1 || len(value) > 1024 || !utf8.ValidString(value) {
		return "", semanticPageInvalid()
	}
	return encodeComponent(value, 1024, "semantic page resource")
}

func semanticPageQuery(limit, maximumExamined, maximumOutputBytes int,
	deadlineMs uint64, continuation string) string {
	query := "limit=" + strconv.Itoa(limit) +
		"&maximum_examined=" + strconv.Itoa(maximumExamined) +
		"&maximum_output_bytes=" + strconv.Itoa(maximumOutputBytes) +
		"&deadline_ms=" + strconv.FormatUint(deadlineMs, 10)
	if continuation != "" {
		query += "&continuation=" + continuation
	}
	return query
}

func parseSemanticDerivedPage(value any, documentID string,
	request SemanticDerivedPageRequest) (SemanticDerivedPage, error) {
	object, rows, snapshot, examined, continuation, err := semanticEnvelope(value, 4, request.MaximumExamined)
	if err != nil || len(object) != 4 || request.SnapshotSeq != nil && *request.SnapshotSeq != snapshot ||
		!validSemanticPageShape(len(rows), examined, continuation, request.Limit) {
		return SemanticDerivedPage{}, semanticPageProtocol()
	}
	for _, row := range rows {
		if err := validateDerivedSemanticRow(row, documentID, snapshot); err != nil {
			return SemanticDerivedPage{}, err
		}
	}
	return SemanticDerivedPage{Rows: rows, SnapshotSeq: snapshot,
		Examined: examined, Continuation: continuation}, nil
}

func parseProjectionRowsPage(value any, projectionSetID string,
	request ProjectionRowsPageRequest) (ProjectionRowsPage, error) {
	object, rows, snapshot, examined, continuation, err := semanticEnvelope(value, 5, request.MaximumExamined)
	if err != nil {
		return ProjectionRowsPage{}, err
	}
	generation, valid := schemaUint(object["generation"])
	if len(object) != 5 || !valid || generation == 0 ||
		request.Generation != nil && *request.Generation != generation ||
		!validSemanticPageShape(len(rows), examined, continuation, request.Limit) {
		return ProjectionRowsPage{}, semanticPageProtocol()
	}
	for _, row := range rows {
		if err := validateProjectionSemanticRow(row, projectionSetID, generation, snapshot); err != nil {
			return ProjectionRowsPage{}, err
		}
	}
	return ProjectionRowsPage{Rows: rows, SnapshotSeq: snapshot, Generation: generation,
		Examined: examined, Continuation: continuation}, nil
}

func semanticEnvelope(value any, fields, maximumExamined int) (map[string]any,
	[]map[string]any, uint64, int, string, error) {
	object, ok := value.(map[string]any)
	if !ok || len(object) != fields {
		return nil, nil, 0, 0, "", semanticPageProtocol()
	}
	rawRows, rowsPresent := object["rows"].([]any)
	snapshot, snapshotPresent := schemaUint(object["snapshot_seq"])
	examined64, examinedPresent := schemaUint(object["examined"])
	rawContinuation, continuationPresent := object["continuation"]
	if !rowsPresent || !snapshotPresent || !examinedPresent || !continuationPresent ||
		examined64 > uint64(maximumExamined) {
		return nil, nil, 0, 0, "", semanticPageProtocol()
	}
	continuation := ""
	if rawContinuation != nil {
		var valid bool
		continuation, valid = rawContinuation.(string)
		if !valid || !validSemanticContinuation(continuation) {
			return nil, nil, 0, 0, "", semanticPageProtocol()
		}
	}
	rows := make([]map[string]any, 0, len(rawRows))
	for _, raw := range rawRows {
		row, valid := raw.(map[string]any)
		if !valid {
			return nil, nil, 0, 0, "", semanticPageProtocol()
		}
		rows = append(rows, row)
	}
	return object, rows, snapshot, int(examined64), continuation, nil
}

func validSemanticPageShape(rows, examined int, continuation string, limit int) bool {
	return rows <= limit && rows <= examined && (continuation == "" || examined > 0)
}

func validateDerivedSemanticRow(row map[string]any, documentID string, snapshot uint64) error {
	if !semanticString(row, "tenant_id") || !semanticString(row, "ontology_id") ||
		!semanticStringEquals(row, "semantic_document_id", documentID) ||
		!semanticPositive(row, "semantic_document_version", 0) ||
		!semanticPositive(row, "ontology_generation", 0) {
		return semanticPageProtocol()
	}
	if _, valid := row["statement"].(map[string]any); !valid {
		return semanticPageProtocol()
	}
	return validateSemanticVisibility(row, snapshot)
}

func validateProjectionSemanticRow(row map[string]any, projectionSetID string,
	generation, snapshot uint64) error {
	if !semanticString(row, "tenant_id") || !semanticString(row, "semantic_document_id") ||
		!semanticStringEquals(row, "projection_set_id", projectionSetID) ||
		!semanticPositive(row, "semantic_document_version", 0) ||
		!semanticPositive(row, "projection_generation", generation) {
		return semanticPageProtocol()
	}
	if _, valid := row["row"].(map[string]any); !valid {
		return semanticPageProtocol()
	}
	return validateSemanticVisibility(row, snapshot)
}

func validateSemanticVisibility(row map[string]any, snapshot uint64) error {
	systemFrom, valid := schemaUint(row["system_from"])
	if !valid || systemFrom == 0 || systemFrom > snapshot {
		return semanticPageProtocol()
	}
	rawSystemTo, present := row["system_to"]
	if !present {
		return semanticPageProtocol()
	}
	if rawSystemTo != nil {
		systemTo, valid := schemaUint(rawSystemTo)
		if !valid || systemTo <= snapshot {
			return semanticPageProtocol()
		}
	}
	return nil
}

func semanticString(row map[string]any, field string) bool {
	value, valid := row[field].(string)
	return valid && len(value) >= 1 && len(value) <= 1024 && utf8.ValidString(value)
}

func semanticStringEquals(row map[string]any, field, expected string) bool {
	value, valid := row[field].(string)
	return valid && value == expected
}

func semanticPositive(row map[string]any, field string, expected uint64) bool {
	value, valid := schemaUint(row[field])
	return valid && value > 0 && (expected == 0 || value == expected)
}

func validSemanticContinuation(value string) bool {
	if len(value) < 1 || len(value) > MaxSemanticPageContinuationBytes {
		return false
	}
	for _, current := range []byte(value) {
		if !(current >= 'a' && current <= 'z' || current >= 'A' && current <= 'Z' ||
			current >= '0' && current <= '9' || current == '_' || current == '-') {
			return false
		}
	}
	return true
}

func semanticPageInvalid() error {
	return invalidRequest("semantic page request exceeds its cursor, row, work, byte or deadline bound")
}

func semanticPageProtocol() error {
	return &ClientError{Kind: FailureProtocol, Message: "semantic page violates its response contract"}
}
