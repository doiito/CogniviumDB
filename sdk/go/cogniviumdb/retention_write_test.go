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
