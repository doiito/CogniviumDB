package cogniviumdb

import (
	"bytes"
	"encoding/json"
	"io"
	"strconv"
	"unicode/utf8"
)

// decodeExactJSON preserves numeric type and u64 precision, with bounded structure.
func decodeExactJSON(body []byte) (any, error) {
	return decodeExactJSONWithLimits(body, 131072, 16384, 16, false)
}

func decodeExactJSONWithLimits(body []byte, maxBytes, maxNodes, maxDepth int, signedNumbers bool) (any, error) {
	if len(body) > maxBytes || !utf8.Valid(body) || !validJSONUnicode(body) {
		return nil, retentionProtocol()
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	nodes := 0
	var value func(int) (any, error)
	value = func(depth int) (any, error) {
		nodes++
		if nodes > maxNodes || depth > maxDepth {
			return nil, retentionProtocol()
		}
		token, err := decoder.Token()
		if err != nil {
			return nil, retentionProtocol()
		}
		switch item := token.(type) {
		case json.Number:
			text := item.String()
			if len(text) > 20 {
				return nil, retentionProtocol()
			}
			if signedNumbers && len(text) > 1 && text[0] == '-' {
				for _, digit := range text[1:] {
					if digit < '0' || digit > '9' {
						return nil, retentionProtocol()
					}
				}
				number, err := strconv.ParseInt(text, 10, 64)
				if err != nil {
					return nil, retentionProtocol()
				}
				return number, nil
			}
			for _, digit := range text {
				if digit < '0' || digit > '9' {
					return nil, retentionProtocol()
				}
			}
			number, err := strconv.ParseUint(text, 10, 64)
			if err != nil {
				return nil, retentionProtocol()
			}
			return number, nil
		case json.Delim:
			if depth >= maxDepth {
				return nil, retentionProtocol()
			}
			if item == '{' {
				object := make(map[string]any)
				for decoder.More() {
					key, err := decoder.Token()
					if err != nil {
						return nil, retentionProtocol()
					}
					name, ok := key.(string)
					if !ok {
						return nil, retentionProtocol()
					}
					if _, exists := object[name]; exists {
						return nil, retentionProtocol()
					}
					entry, err := value(depth + 1)
					if err != nil {
						return nil, err
					}
					object[name] = entry
				}
				end, err := decoder.Token()
				if err != nil || end != json.Delim('}') {
					return nil, retentionProtocol()
				}
				return object, nil
			}
			if item == '[' {
				array := make([]any, 0)
				for decoder.More() {
					entry, err := value(depth + 1)
					if err != nil {
						return nil, err
					}
					array = append(array, entry)
				}
				end, err := decoder.Token()
				if err != nil || end != json.Delim(']') {
					return nil, retentionProtocol()
				}
				return array, nil
			}
			return nil, retentionProtocol()
		default:
			return token, nil
		}
	}
	result, err := value(0)
	if err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, retentionProtocol()
	}
	return result, nil
}

func retentionProtocol() error {
	return &ClientError{Kind: FailureProtocol, Message: "invalid retention logical DTO"}
}
