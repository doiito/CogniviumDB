package cogniviumdb

import (
	"reflect"
	"testing"
)

func TestRetentionScrubSurface(t *testing.T) {
	for _, name := range []string{"ScrubRetentionGeneration", "ScrubRetentionGenerationWithOptions"} {
		if _, ok := reflect.TypeOf((*Client)(nil)).MethodByName(name); !ok {
			t.Fatalf("missing explicit fresh scrub method %s", name)
		}
	}
}
