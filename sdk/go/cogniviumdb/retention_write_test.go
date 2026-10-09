package cogniviumdb

import (
	"reflect"
	"testing"
)

func TestRetentionWriteSurface(t *testing.T) {
	for _, name := range []string{"RegisterRetentionGeneration", "BuildRetentionGeneration", "FailRetentionGeneration"} {
		if _, ok := reflect.TypeOf((*Client)(nil)).MethodByName(name); !ok {
			t.Fatalf("missing explicit management method %s", name)
		}
	}
}

func TestRetentionExactUnicodeRejectsLoneSurrogate(t *testing.T) {
	for _, raw := range []string{`{"trace_id":"\ud800"}`, `{"trace_id":"\udc00"}`} {
		if _, err := decodeExactJSON([]byte(raw)); err == nil {
			t.Fatalf("exact DTO accepted a lossy Unicode string: %s", raw)
		}
	}
}
