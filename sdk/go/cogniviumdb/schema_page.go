package cogniviumdb

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"unicode/utf8"
)

const (
	MaxSchemaPageRows              = 64
	MaxSchemaPageContinuationBytes = 4 * 1024
	MaxSchemaPageOutputBytes       = 16 * 1024 * 1024
)

type SchemaCatalogKind string

const (
	SchemaCatalogContext       SchemaCatalogKind = "context"
	SchemaCatalogShapeSet      SchemaCatalogKind = "shape_set"
	SchemaCatalogOntology      SchemaCatalogKind = "ontology"
	SchemaCatalogProjectionSet SchemaCatalogKind = "projection_set"
)

type SchemaPageRequest struct {
	Continuation       string
	Limit              int
	MaximumOutputBytes int
	DeadlineMs         uint64
}

func DefaultSchemaPageRequest() SchemaPageRequest {
	return SchemaPageRequest{Limit: 16, MaximumOutputBytes: 4 * 1024 * 1024, DeadlineMs: 1000}
}

type SchemaCatalogPage struct {
	Rows         []map[string]any
	Revision     uint64
	Examined     int
	Continuation string
}

func (request SchemaPageRequest) validate() error {
	if request.Limit < 1 || request.Limit > MaxSchemaPageRows ||
		request.MaximumOutputBytes < 2*1024 || request.MaximumOutputBytes > MaxSchemaPageOutputBytes ||
		request.DeadlineMs < 1 || request.DeadlineMs > 30000 ||
		request.Continuation != "" && !validSchemaContinuation(request.Continuation) {
		return invalidRequest("schema page request exceeds its cursor, row, byte or deadline bound")
	}
	return nil
}

func SchemaPageEndpoint(kind SchemaCatalogKind, request SchemaPageRequest) (Endpoint, error) {
	if err := request.validate(); err != nil {
		return Endpoint{}, err
	}
	path, err := schemaPagePath(kind)
	if err != nil {
		return Endpoint{}, err
	}
	path += "?limit=" + strconv.Itoa(request.Limit) +
		"&maximum_output_bytes=" + strconv.Itoa(request.MaximumOutputBytes) +
		"&deadline_ms=" + strconv.FormatUint(request.DeadlineMs, 10)
	if request.Continuation != "" {
		path += "&continuation=" + request.Continuation
	}
	endpoint := fixed(http.MethodGet, path, false, bodyForbidden)
	endpoint.maxResponseBytes = int64(request.MaximumOutputBytes)
	return endpoint, nil
}

func (client *Client) SchemaPage(ctx context.Context, kind SchemaCatalogKind, request SchemaPageRequest) (*SchemaCatalogPage, error) {
	endpoint, err := SchemaPageEndpoint(kind, request)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(ctx, endpoint, nil, RequestOptions{})
	if err != nil {
		return nil, err
	}
	value, err := decodeSchemaJSON(response.Body, request.MaximumOutputBytes, request.MaximumOutputBytes, 128)
	if err != nil {
		return nil, err
	}
	page, err := parseSchemaPage(value, kind, request)
	if err != nil {
		return nil, err
	}
	return &page, nil
}

func (client *Client) ContextPage(ctx context.Context, request SchemaPageRequest) (*SchemaCatalogPage, error) {
	return client.SchemaPage(ctx, SchemaCatalogContext, request)
}

func (client *Client) ShapeSetPage(ctx context.Context, request SchemaPageRequest) (*SchemaCatalogPage, error) {
	return client.SchemaPage(ctx, SchemaCatalogShapeSet, request)
}

func (client *Client) OntologyPage(ctx context.Context, request SchemaPageRequest) (*SchemaCatalogPage, error) {
	return client.SchemaPage(ctx, SchemaCatalogOntology, request)
}

func (client *Client) ProjectionSetPage(ctx context.Context, request SchemaPageRequest) (*SchemaCatalogPage, error) {
	return client.SchemaPage(ctx, SchemaCatalogProjectionSet, request)
}

func schemaPagePath(kind SchemaCatalogKind) (string, error) {
	switch kind {
	case SchemaCatalogContext:
		return "/v1/schema/contexts/pages", nil
	case SchemaCatalogShapeSet:
		return "/v1/schema/shapes/pages", nil
	case SchemaCatalogOntology:
		return "/v1/schema/ontologies/pages", nil
	case SchemaCatalogProjectionSet:
		return "/v1/schema/projections/pages", nil
	default:
		return "", invalidRequest("unknown schema catalog kind")
	}
}

func schemaIdentityField(kind SchemaCatalogKind) (string, bool, error) {
	switch kind {
	case SchemaCatalogContext:
		return "content_hash", false, nil
	case SchemaCatalogShapeSet:
		return "shape_set_id", true, nil
	case SchemaCatalogOntology:
		return "ontology_id", true, nil
	case SchemaCatalogProjectionSet:
		return "projection_set_id", true, nil
	default:
		return "", false, invalidRequest("unknown schema catalog kind")
	}
}

func parseSchemaPage(value any, kind SchemaCatalogKind, request SchemaPageRequest) (SchemaCatalogPage, error) {
	object, ok := value.(map[string]any)
	if !ok || len(object) != 4 {
		return SchemaCatalogPage{}, schemaPageProtocol()
	}
	rawRows, rowsPresent := object["rows"].([]any)
	revision, revisionPresent := schemaUint(object["revision"])
	examined64, examinedPresent := schemaUint(object["examined"])
	continuationValue, continuationPresent := object["continuation"]
	if !rowsPresent || !revisionPresent || !examinedPresent || !continuationPresent ||
		examined64 > uint64(request.Limit) {
		return SchemaCatalogPage{}, schemaPageProtocol()
	}
	continuation := ""
	if continuationValue != nil {
		var valid bool
		continuation, valid = continuationValue.(string)
		if !valid || !validSchemaContinuation(continuation) {
			return SchemaCatalogPage{}, schemaPageProtocol()
		}
	}
	rows := make([]map[string]any, 0, len(rawRows))
	for _, raw := range rawRows {
		row, valid := raw.(map[string]any)
		if !valid {
			return SchemaCatalogPage{}, schemaPageProtocol()
		}
		rows = append(rows, row)
	}
	examined := int(examined64)
	if len(rows) > request.Limit || examined < len(rows) || examined > len(rows)+1 ||
		len(rows) == 0 && (examined != 0 || continuation != "") ||
		continuation != "" && revision == 0 {
		return SchemaCatalogPage{}, schemaPageProtocol()
	}
	field, generationKey, err := schemaIdentityField(kind)
	if err != nil {
		return SchemaCatalogPage{}, err
	}
	previousID := ""
	var previousGeneration uint64
	for index, row := range rows {
		id, valid := row[field].(string)
		if !valid || len(id) == 0 || len(id) > 1024 {
			return SchemaCatalogPage{}, schemaPageProtocol()
		}
		generation := uint64(0)
		if generationKey {
			if generation, valid = schemaUint(row["generation"]); !valid || generation == 0 {
				return SchemaCatalogPage{}, schemaPageProtocol()
			}
		}
		if index > 0 && (id < previousID || id == previousID && generation <= previousGeneration) {
			return SchemaCatalogPage{}, schemaPageProtocol()
		}
		previousID, previousGeneration = id, generation
	}
	return SchemaCatalogPage{Rows: rows, Revision: revision, Examined: examined, Continuation: continuation}, nil
}

func schemaUint(value any) (uint64, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	parsed, err := strconv.ParseUint(number.String(), 10, 64)
	return parsed, err == nil
}

func validSchemaContinuation(value string) bool {
	if len(value) == 0 || len(value) > MaxSchemaPageContinuationBytes {
		return false
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		if !(current >= 'a' && current <= 'z' || current >= 'A' && current <= 'Z' ||
			current >= '0' && current <= '9' || current == '_' || current == '-') {
			return false
		}
	}
	return true
}

func decodeSchemaJSON(body []byte, maximumBytes, maximumNodes, maximumDepth int) (any, error) {
	if len(body) == 0 || len(body) > maximumBytes || !utf8.Valid(body) || !validJSONUnicode(body) ||
		maximumNodes < 1 || maximumDepth < 1 {
		return nil, schemaPageProtocol()
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	nodes := 0
	var decode func(int) (any, error)
	decode = func(depth int) (any, error) {
		nodes++
		if nodes > maximumNodes || depth > maximumDepth {
			return nil, schemaPageProtocol()
		}
		token, err := decoder.Token()
		if err != nil {
			return nil, schemaPageProtocol()
		}
		delimiter, container := token.(json.Delim)
		if !container {
			return token, nil
		}
		if depth >= maximumDepth {
			return nil, schemaPageProtocol()
		}
		switch delimiter {
		case '{':
			object := make(map[string]any)
			for decoder.More() {
				key, keyError := decoder.Token()
				name, valid := key.(string)
				if keyError != nil || !valid {
					return nil, schemaPageProtocol()
				}
				if _, duplicate := object[name]; duplicate {
					return nil, schemaPageProtocol()
				}
				entry, entryError := decode(depth + 1)
				if entryError != nil {
					return nil, entryError
				}
				object[name] = entry
			}
			end, endError := decoder.Token()
			if endError != nil || end != json.Delim('}') {
				return nil, schemaPageProtocol()
			}
			return object, nil
		case '[':
			array := make([]any, 0)
			for decoder.More() {
				entry, entryError := decode(depth + 1)
				if entryError != nil {
					return nil, entryError
				}
				array = append(array, entry)
			}
			end, endError := decoder.Token()
			if endError != nil || end != json.Delim(']') {
				return nil, schemaPageProtocol()
			}
			return array, nil
		default:
			return nil, schemaPageProtocol()
		}
	}
	value, err := decode(0)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, schemaPageProtocol()
	}
	return value, nil
}

func schemaPageProtocol() error {
	return &ClientError{Kind: FailureProtocol, Message: "schema page violates its response contract"}
}
