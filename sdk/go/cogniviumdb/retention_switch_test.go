package cogniviumdb

import (
	"reflect"
	"testing"
)

func TestRetentionSwitchSurface(t *testing.T) {
	for _, name := range []string{"ActivateRetentionGeneration", "ActivateRetentionGenerationWithOptions", "RollbackRetentionGeneration", "RollbackRetentionGenerationWithOptions"} {
		if _, ok := reflect.TypeOf((*Client)(nil)).MethodByName(name); !ok {
			t.Fatalf("missing explicit switch method %s", name)
		}
	}
}
