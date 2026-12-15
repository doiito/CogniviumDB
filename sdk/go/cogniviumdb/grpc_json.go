package cogniviumdb

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"unicode/utf8"
)

const (
	grpcMaximumJSONDepth = 128
	grpcMaximumJSONNodes = 1_000_000
)

type QueryExecution string

const (
	QueryExecutionMaterialized QueryExecution = "materialized"
	QueryExecutionStreaming    QueryExecution = "streaming"
	QueryExecutionAuto         QueryExecution = "auto"
)

type QueryPage struct {
	Rows         []any
	Continuation *string
	Complete     bool
}

func encodeGRPCQuery(query map[string]any) ([]byte, error) {
	if query == nil {
		return nil, invalidRequest("gRPC query must be a non-nil object")
	}
	nodes := 0
	if err := validateGRPCQueryValue(query, 0, &nodes); err != nil {
		return nil, err
	}
	body, err := json.Marshal(query)
	if err != nil {
		return nil, invalidRequest("gRPC query must be finite UTF-8 JSON")
	}
	return body, nil
}

func validateGRPCQueryValue(value any, depth int, nodes *int) error {
	*nodes++
	if *nodes > grpcMaximumJSONNodes || depth > grpcMaximumJSONDepth {
		return invalidRequest("gRPC query JSON structure exceeds its boundary")
	}
	switch item := value.(type) {
	case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return nil
	case string:
		if !utf8.ValidString(item) {
			return invalidRequest("gRPC query strings must be valid UTF-8")
		}
		return nil
	case float32:
		if math.IsNaN(float64(item)) || math.IsInf(float64(item), 0) {
			return invalidRequest("gRPC query numbers must be finite")
		}
		return nil
	case float64:
		if math.IsNaN(item) || math.IsInf(item, 0) {
			return invalidRequest("gRPC query numbers must be finite")
		}
		return nil
	case json.Number:
		if !validFiniteGRPCNumber(item.String()) {
			return invalidRequest("gRPC query numbers must be finite JSON numbers")
		}
		return nil
	case map[string]any:
		if depth >= grpcMaximumJSONDepth {
			return invalidRequest("gRPC query JSON structure exceeds its boundary")
		}
		for key, child := range item {
			if !utf8.ValidString(key) {
				return invalidRequest("gRPC query keys must be valid UTF-8")
			}
			if err := validateGRPCQueryValue(child, depth+1, nodes); err != nil {
				return err
			}
		}
		return nil
	case []any:
		if depth >= grpcMaximumJSONDepth {
			return invalidRequest("gRPC query JSON structure exceeds its boundary")
		}
		for _, child := range item {
			if err := validateGRPCQueryValue(child, depth+1, nodes); err != nil {
				return err
			}
		}
		return nil
	default:
		return invalidRequest("gRPC query contains an unsupported JSON value")
	}
}

func decodeGRPCQueryPageJSON(body []byte, maximumBytes int64) (QueryPage, error) {
	if len(body) == 0 || int64(len(body)) > maximumBytes || maximumBytes < 1 ||
		!utf8.Valid(body) || !validJSONUnicode(body) {
		if int64(len(body)) > maximumBytes && maximumBytes > 0 {
			return QueryPage{}, grpcResponseTooLarge(maximumBytes)
		}
		return QueryPage{}, grpcProtocol("gRPC query page is not bounded UTF-8 JSON")
	}
	value, err := decodeGRPCJSON(body, grpcMaximumJSONNodes, grpcMaximumJSONDepth)
	if err != nil {
		return QueryPage{}, err
	}
	object, valid := value.(map[string]any)
	if !valid {
		return QueryPage{}, grpcProtocol("gRPC query page is not an object")
	}
	rows, rowsPresent := object["rows"].([]any)
	complete, completePresent := object["complete"].(bool)
	continuationValue, continuationPresent := object["continuation"]
	if !rowsPresent || !completePresent || !continuationPresent {
		return QueryPage{}, grpcProtocol("gRPC query page has invalid rows or continuation")
	}
	var continuation *string
	if continuationValue != nil {
		text, ok := continuationValue.(string)
		if !ok {
			return QueryPage{}, grpcProtocol("gRPC query page has invalid rows or continuation")
		}
		continuation = &text
	}
	if complete && continuation != nil {
		return QueryPage{}, grpcProtocol("complete gRPC query page unexpectedly returned a continuation")
	}
	if !complete && (continuation == nil || len(*continuation) < 1 || len(*continuation) > 128) {
		return QueryPage{}, grpcProtocol("incomplete gRPC query page omitted a bounded continuation")
	}
	return QueryPage{Rows: rows, Continuation: continuation, Complete: complete}, nil
}

func decodeGRPCJSON(body []byte, maximumNodes, maximumDepth int) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	nodes := 0
	var decode func(int) (any, error)
	decode = func(depth int) (any, error) {
		nodes++
		if nodes > maximumNodes || depth > maximumDepth {
			return nil, grpcProtocol("gRPC query page JSON structure exceeds its boundary")
		}
		token, err := decoder.Token()
		if err != nil {
			return nil, grpcProtocol("gRPC query page is not valid JSON")
		}
		switch item := token.(type) {
		case json.Number:
			if !validFiniteGRPCNumber(item.String()) {
				return nil, grpcProtocol("gRPC query page number is not finite")
			}
			return item, nil
		case json.Delim:
			if depth >= maximumDepth {
				return nil, grpcProtocol("gRPC query page JSON structure exceeds its boundary")
			}
			switch item {
			case '{':
				object := make(map[string]any)
				for decoder.More() {
					key, keyErr := decoder.Token()
					name, ok := key.(string)
					if keyErr != nil || !ok {
						return nil, grpcProtocol("gRPC query page object key is invalid")
					}
					if _, duplicate := object[name]; duplicate {
						return nil, grpcProtocol("gRPC query page contains a duplicate key")
					}
					child, childErr := decode(depth + 1)
					if childErr != nil {
						return nil, childErr
					}
					object[name] = child
				}
				end, endErr := decoder.Token()
				if endErr != nil || end != json.Delim('}') {
					return nil, grpcProtocol("gRPC query page object is truncated")
				}
				return object, nil
			case '[':
				array := make([]any, 0)
				for decoder.More() {
					child, childErr := decode(depth + 1)
					if childErr != nil {
						return nil, childErr
					}
					array = append(array, child)
				}
				end, endErr := decoder.Token()
				if endErr != nil || end != json.Delim(']') {
					return nil, grpcProtocol("gRPC query page array is truncated")
				}
				return array, nil
			default:
				return nil, grpcProtocol("gRPC query page JSON delimiter is invalid")
			}
		default:
			return token, nil
		}
	}
	value, err := decode(0)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, grpcProtocol("gRPC query page has trailing JSON")
	}
	return value, nil
}

func validFiniteGRPCNumber(value string) bool {
	if len(value) == 0 || (value[0] != '-' && (value[0] < '0' || value[0] > '9')) || !json.Valid([]byte(value)) {
		return false
	}
	parsed, err := strconv.ParseFloat(value, 64)
	return err == nil && !math.IsInf(parsed, 0) && !math.IsNaN(parsed)
}
