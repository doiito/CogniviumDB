package cogniviumdb

import (
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func TestRetentionTerminalClosedProof(t *testing.T) {
	fixture := reclamationFixture(t)
	for _, field := range []string{"operation", "generations", "state", "commit_seq", "trace_id", "idempotent_replay"} {
		t.Run("receipt/"+field, func(t *testing.T) {
			item := retentionValue(t, fixture["reclaim_response"]).(map[string]any)
			receipt := item["receipt"].(map[string]any)
			delete(receipt, field)
			_, err := parseRetentionTerminal(retentionBytes(t, item), RetentionReclaimRetired, reclamationSet())
			requireRetentionKind(t, err, FailureProtocol)
		})
	}
	for _, field := range []string{"quarantined", "quarantined_bytes", "physical_pending"} {
		for _, value := range []any{nil, true, "1", -1, 1.5, uint64(math.MaxUint64)} {
			if field == "quarantined_bytes" && value == uint64(math.MaxUint64) {
				continue
			}
			item := retentionValue(t, fixture["reclaim_response"]).(map[string]any)
			item["physical_progress"].(map[string]any)[field] = value
			_, err := parseRetentionTerminal(retentionBytes(t, item), RetentionReclaimRetired, reclamationSet())
			requireRetentionKind(t, err, FailureProtocol)
		}
	}
	for _, edit := range []func(map[string]any){func(m map[string]any) { m["extra"] = true }, func(m map[string]any) { delete(m, "physical_progress") }, func(m map[string]any) { m["physical_progress"] = nil }, func(m map[string]any) { m["receipt"].(map[string]any)["operation"] = "discard_failed" }, func(m map[string]any) { m["receipt"].(map[string]any)["generations"] = []uint64{1, 2} }, func(m map[string]any) { m["receipt"].(map[string]any)["commit_seq"] = uint64(0) }, func(m map[string]any) { m["receipt"].(map[string]any)["trace_id"] = " bad" }, func(m map[string]any) { m["receipt"].(map[string]any)["trace_id"] = "a\nb" }, func(m map[string]any) { m["receipt"].(map[string]any)["idempotent_replay"] = true }, func(m map[string]any) { m["physical_progress"].(map[string]any)["quarantined"] = uint64(0) }} {
		item := retentionValue(t, fixture["reclaim_response"]).(map[string]any)
		edit(item)
		_, err := parseRetentionTerminal(retentionBytes(t, item), RetentionReclaimRetired, reclamationSet())
		requireRetentionKind(t, err, FailureProtocol)
	}
	replay := retentionValue(t, fixture["reclaim_response"]).(map[string]any)
	replay["receipt"].(map[string]any)["idempotent_replay"] = true
	replay["physical_progress"] = nil
	response, err := parseRetentionTerminal(retentionBytes(t, replay), RetentionReclaimRetired, reclamationSet())
	if err != nil || !response.Receipt.IdempotentReplay || response.PhysicalProgress != nil {
		t.Fatal("original replay", err)
	}
	for _, bad := range []string{`{"receipt":null,"rece\u0069pt":null}`, `{"receipt":{"trace_id":"\uＦＦＦＦ"}}`, strings.Repeat(" ", 8193), string([]byte{0xff})} {
		_, err := parseRetentionTerminal([]byte(bad), RetentionReclaimRetired, reclamationSet())
		requireRetentionKind(t, err, FailureProtocol)
	}
}

func planToken(after uint64) map[string]any {
	epoch := make([]uint64, 16)
	mac := make([]uint64, 32)
	return map[string]any{"cursor": map[string]any{"version": uint64(1), "catalog_epoch": epoch, "revision": uint64(math.MaxUint64), "after_generation": after, "state": nil, "authentication": mac}, "observed_head": uint64(math.MaxUint64)}
}
func TestRetentionReclamationPlanClosedAndPagination(t *testing.T) {
	fixture := reclamationFixture(t)
	request := DefaultRetentionReclamationPlanRequest(RetentionReclaimRetired)
	for _, field := range []string{"operation", "revision", "observed_head", "minimum_retired_commits", "examined", "rows", "continuation"} {
		item := retentionValue(t, fixture["plan_response"]).(map[string]any)
		delete(item, field)
		_, err := parseRetentionPlan(retentionBytes(t, item), request, nil)
		requireRetentionKind(t, err, FailureProtocol)
	}
	for _, edit := range []func(map[string]any){func(m map[string]any) { m["extra"] = true }, func(m map[string]any) { m["operation"] = "discard_failed" }, func(m map[string]any) { m["examined"] = uint64(1) }, func(m map[string]any) { m["examined"] = uint64(257) }, func(m map[string]any) { m["minimum_retired_commits"] = uint64(2) }, func(m map[string]any) { m["rows"].([]any)[0].(map[string]any)["retired_at"] = nil }, func(m map[string]any) { m["rows"].([]any)[0].(map[string]any)["disposition"] = "grace_pending" }, func(m map[string]any) { m["rows"].([]any)[1].(map[string]any)["generation"] = uint64(1) }, func(m map[string]any) { m["rows"].([]any)[1].(map[string]any)["disposition"] = "eligible" }, func(m map[string]any) { m["continuation"] = planToken(1) }} {
		item := retentionValue(t, fixture["plan_response"]).(map[string]any)
		edit(item)
		_, err := parseRetentionPlan(retentionBytes(t, item), request, nil)
		requireRetentionKind(t, err, FailureProtocol)
	}
	item := retentionValue(t, fixture["plan_response"]).(map[string]any)
	item["continuation"] = planToken(2)
	first, err := parseRetentionPlan(retentionBytes(t, item), request, nil)
	if err != nil || first.Continuation == nil {
		t.Fatal("bounded token", err)
	}
	request.Continuation = first.Continuation
	snapshot, old, err := retentionPlanSnapshot(&request)
	if err != nil {
		t.Fatal(err)
	}
	*request.Continuation = "mutated" // Neither the encoded request nor private cursor aliases caller data.
	if snapshot.Continuation == request.Continuation || *snapshot.Continuation == "mutated" {
		t.Fatal("continuation aliases caller")
	}
	item["rows"] = []any{}
	item["examined"] = uint64(1)
	item["continuation"] = planToken(3)
	second, err := parseRetentionPlan(retentionBytes(t, item), snapshot, old)
	if err != nil || len(second.Rows) != 0 {
		t.Fatal("empty progressing page", err)
	}
	for _, edit := range []func(map[string]any){func(m map[string]any) { m["observed_head"] = uint64(3) }, func(m map[string]any) { m["revision"] = uint64(3) }, func(m map[string]any) { m["examined"] = uint64(0) }, func(m map[string]any) { m["continuation"] = planToken(2) }, func(m map[string]any) {
		m["continuation"].(map[string]any)["cursor"].(map[string]any)["catalog_epoch"].([]uint64)[0] = 1
	}} {
		value := retentionValue(t, retentionBytes(t, item)).(map[string]any)
		// Rebuild token so mutations address its concrete unsigned representation.
		value["continuation"] = planToken(3)
		edit(value)
		_, err = parseRetentionPlan(retentionBytes(t, value), snapshot, old)
		requireRetentionKind(t, err, FailureProtocol)
	}
	grace := retentionValue(t, fixture["plan_response"]).(map[string]any)
	row := grace["rows"].([]any)[0].(map[string]any)
	row["retired_at"] = uint64(math.MaxUint64)
	row["disposition"] = "grace_pending"
	if _, err = parseRetentionPlan(retentionBytes(t, grace), DefaultRetentionReclamationPlanRequest(RetentionReclaimRetired), nil); err != nil {
		t.Fatal("valid grace pending", err)
	}
	request = DefaultRetentionReclamationPlanRequest(RetentionDiscardFailed)
	grace["operation"] = "discard_failed"
	row["state"] = "failed"
	row["retired_at"] = nil
	row["disposition"] = "busy"
	if _, err = parseRetentionPlan(retentionBytes(t, grace), request, nil); err != nil {
		t.Fatal("valid failed busy", err)
	}
	for _, bad := range [][]byte{[]byte(strings.Repeat(" ", 32769)), []byte(`{"revision":1,"revisio\u006e":1}`), []byte(`{"trace":"\uＦＦＦＦ"}`), {0xff}} {
		_, err = parseRetentionPlan(bad, request, nil)
		requireRetentionKind(t, err, FailureProtocol)
	}
	encoded, _ := json.Marshal(planToken(2))
	text := string(encoded)
	request.Continuation = &text
	if _, _, err = retentionPlanSnapshot(&request); err != nil {
		t.Fatal(err)
	}
}
