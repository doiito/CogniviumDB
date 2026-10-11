package cogniviumdb

import (
	"reflect"
	"testing"
)

func TestRetentionCatchUpSurface(t *testing.T) {
	for _, name := range []string{"CatchUpRetentionGeneration", "RetentionCatchUpStatus", "AdvanceRetentionCatchUpSession",
		"ActivateRetentionCatchUpSession", "RollbackRetentionCatchUpSession", "RefreshRetentionCatchUpSession", "CancelRetentionCatchUpSession"} {
		for _, suffix := range []string{"", "WithOptions"} {
			if _, ok := reflect.TypeOf((*Client)(nil)).MethodByName(name + suffix); !ok {
				t.Fatalf("missing explicit retention catch-up method %s", name+suffix)
			}
		}
	}
}
