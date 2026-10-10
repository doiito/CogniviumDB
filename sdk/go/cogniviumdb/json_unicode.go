package cogniviumdb

// encoding/json replaces lone surrogate escapes. Exact DTOs must not be lossy.
// Syntax, numeric and structural validation remain with decodeExactJSON.
func validJSONUnicode(body []byte) bool {
	quoted := false
	for index := 0; index < len(body); index++ {
		if body[index] == '"' {
			quoted = !quoted
			continue
		}
		if !quoted || body[index] != '\\' {
			continue
		}
		index++
		if index >= len(body) {
			return false
		}
		if body[index] != 'u' {
			continue
		}
		first, ok := jsonUnicodeUnit(body, index+1)
		if !ok {
			return false
		}
		index += 4
		if first >= 0xd800 && first <= 0xdbff {
			if index+7 > len(body) || body[index+1] != '\\' || body[index+2] != 'u' {
				return false
			}
			second, ok := jsonUnicodeUnit(body, index+3)
			if !ok || second < 0xdc00 || second > 0xdfff {
				return false
			}
			index += 6
		} else if first >= 0xdc00 && first <= 0xdfff {
			return false
		}
	}
	return true
}
func jsonUnicodeUnit(body []byte, start int) (uint16, bool) {
	if start+4 > len(body) {
		return 0, false
	}
	var value uint16
	for _, digit := range body[start : start+4] {
		value <<= 4
		switch {
		case digit >= '0' && digit <= '9':
			value += uint16(digit - '0')
		case digit >= 'a' && digit <= 'f':
			value += uint16(digit - 'a' + 10)
		case digit >= 'A' && digit <= 'F':
			value += uint16(digit - 'A' + 10)
		default:
			return 0, false
		}
	}
	return value, true
}
