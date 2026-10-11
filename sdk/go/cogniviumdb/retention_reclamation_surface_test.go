package cogniviumdb

import (
	"reflect"
	"testing"
)

func TestRetentionReclamationSurface(t *testing.T) {
	for _, name := range []string{"PlanRetentionReclamation", "PlanRetentionReclamationWithOptions", "ReclaimRetentionGenerations", "ReclaimRetentionGenerationsWithOptions", "DiscardFailedRetentionGenerations", "DiscardFailedRetentionGenerationsWithOptions"} {
		if _, ok := reflect.TypeOf((*Client)(nil)).MethodByName(name); !ok {
			t.Fatalf("missing explicit reclamation helper %s", name)
		}
	}
}
