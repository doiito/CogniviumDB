package cogniviumdb

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
)

func reclamationFixture(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	body, err := os.ReadFile("../../contract/v1-retention-reclamation.json")
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]json.RawMessage
	if err = json.Unmarshal(body, &value); err != nil {
		t.Fatal(err)
	}
	return value
}
func reclamationSet() []uint64 { return []uint64{1, math.MaxUint64} }

func TestRetentionReclamationGoldenAndSnapshot(t *testing.T) {
	fixture := reclamationFixture(t)
	for _, kind := range []RetentionTerminalKind{RetentionReclaimRetired, RetentionDiscardFailed} {
		t.Run(string(kind), func(t *testing.T) {
			set := reclamationSet()
			reclaim := NewRetentionReclaimRequest(set, math.MaxUint64)
			discard := NewRetentionDiscardFailedRequest(set, math.MaxUint64)
			name, path := "reclaim", "reclaim"
			if kind == RetentionDiscardFailed {
				name, path = "discard", "discard-failed"
			}
			expected := retentionValue(t, fixture[name+"_request"]).(map[string]any)
			expected["limits"] = retentionValue(t, fixture["plan_request"]).(map[string]any)["limits"]
			calls := 0
			client := retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != "POST" || r.URL.RequestURI() != "/v1/retention/"+path || r.Header.Get("Idempotency-Key") != "stable-key" || r.GetBody != nil {
					t.Fatal("fixed terminal route/key")
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(expected, retentionValue(t, body)) {
					t.Fatal("complete normalized request", string(body))
				}
				set[0] = 7
				reclaim.ExpectedCatalogRevision = 1
				discard.ExpectedCatalogRevision = 1
				return retentionWriteHTTP(fixture[name+"_response"], 200), nil
			}), 0)
			var response *RetentionTerminalHTTPResponse
			var err error
			if kind == RetentionReclaimRetired {
				response, err = client.ReclaimRetentionGenerations(context.Background(), "stable-key", &reclaim)
			} else {
				response, err = client.DiscardFailedRetentionGenerations(context.Background(), "stable-key", &discard)
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(retentionValue(t, retentionBytes(t, response)), retentionValue(t, fixture[name+"_response"])) || calls != 1 {
				t.Fatal("exact receipt/progress drift")
			}
			response.Receipt.Generations[0] = 99
			if set[0] != 7 {
				t.Fatal("response aliases caller")
			}
		})
	}
	request := DefaultRetentionReclamationPlanRequest(RetentionReclaimRetired)
	calls := 0
	client := retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		body, _ := io.ReadAll(r.Body)
		if r.URL.RequestURI() != "/v1/retention/reclamation-plan" || r.Method != "POST" || r.Header.Get("Idempotency-Key") != "" || r.GetBody != nil || !reflect.DeepEqual(retentionValue(t, body), retentionValue(t, fixture["plan_request"])) {
			t.Fatal("fixed complete plan request")
		}
		request.MinimumRetiredCommits = 999
		request.Limit = 1
		return retentionWriteHTTP(fixture["plan_response"], 200), nil
	}), 0)
	response, err := client.PlanRetentionReclamationWithOptions(context.Background(), &request, RequestOptions{Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(retentionValue(t, retentionBytes(t, response)), retentionValue(t, fixture["plan_response"])) || calls != 1 {
		t.Fatal("exact plan drift")
	}
}

func TestRetentionReclamationPersistenceAtomic(t *testing.T) {
	original := NewRetentionReclaimRequest(reclamationSet(), math.MaxUint64)
	original.MinimumRetiredCommits = math.MaxUint64
	original.Limits.MaximumCandidates = math.MaxUint64
	body, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var restored RetentionReclaimRequest
	if err = json.Unmarshal(body, &restored); err != nil || !reflect.DeepEqual(restored, original) {
		t.Fatal("reclaim persistence", err)
	}
	failed := NewRetentionDiscardFailedRequest(reclamationSet(), math.MaxUint64)
	discardBody, err := json.Marshal(failed)
	if err != nil {
		t.Fatal(err)
	}
	var failedRestored RetentionDiscardFailedRequest
	if err = json.Unmarshal(discardBody, &failedRestored); err != nil || !reflect.DeepEqual(failed, failedRestored) {
		t.Fatal("discard persistence", err)
	}
	for _, reclaim := range []bool{true, false} {
		text := string(discardBody)
		if reclaim {
			text = string(body)
		}
		var object map[string]json.RawMessage
		if err = json.Unmarshal([]byte(text), &object); err != nil {
			t.Fatal(err)
		}
		bad := []string{"{}", "null", `{"extra":"` + strings.Repeat("x", 8193) + `"}`, `{"generations":[1],` + text[1:], `{"generatio\u006es":[1],` + text[1:], strings.Replace(text, `"generations":[1,18446744073709551615]`, `"generations":[2,1]`, 1), strings.Replace(text, `18446744073709551615`, `18446744073709551616`, 1), strings.Replace(text, `"expected_catalog_revision":18446744073709551615`, `"expected_catalog_revision":1.0`, 1), strings.Replace(text, `"deadline_ms":30000`, `"deadline_ms":604800001`, 1), strings.Replace(text, `"limits":`, `"extra":1,"limits":`, 1)}
		for field := range object {
			copy := make(map[string]json.RawMessage)
			for k, v := range object {
				copy[k] = v
			}
			delete(copy, field)
			missing, _ := json.Marshal(copy)
			bad = append(bad, string(missing))
		}
		for i, text := range bad {
			t.Run(map[bool]string{true: "reclaim", false: "discard"}[reclaim]+"/"+string(rune('a'+i)), func(t *testing.T) {
				if reclaim {
					err = json.Unmarshal([]byte(text), &restored)
					if !reflect.DeepEqual(restored, original) {
						t.Fatal("failed decode mutated receiver")
					}
				} else {
					err = json.Unmarshal([]byte(text), &failedRestored)
					if !reflect.DeepEqual(failedRestored, failed) {
						t.Fatal("failed decode mutated receiver")
					}
				}
				requireRetentionKind(t, err, FailureInvalidRequest)
			})
		}
	}
	var nilReclaim *RetentionReclaimRequest
	var nilDiscard *RetentionDiscardFailedRequest
	requireRetentionKind(t, nilReclaim.UnmarshalJSON(body), FailureInvalidRequest)
	requireRetentionKind(t, nilDiscard.UnmarshalJSON(discardBody), FailureInvalidRequest)
}

func TestRetentionReclamationInvalidAdmission(t *testing.T) {
	calls := 0
	client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { calls++; return nil, io.ErrUnexpectedEOF }), 0)
	for _, set := range [][]uint64{nil, {}, {0}, {2, 1}, {1, 1}, make([]uint64, 257)} {
		reclaim := NewRetentionReclaimRequest(set, 1)
		discard := NewRetentionDiscardFailedRequest(set, 1)
		_, err := client.ReclaimRetentionGenerations(context.Background(), "key", &reclaim)
		requireRetentionKind(t, err, FailureInvalidRequest)
		_, err = client.DiscardFailedRetentionGenerations(context.Background(), "key", &discard)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	reclaim := NewRetentionReclaimRequest(reclamationSet(), 1)
	discard := NewRetentionDiscardFailedRequest(reclamationSet(), 1)
	for _, options := range []RequestOptions{{}, {IdempotencyKey: " key"}, {IdempotencyKey: "x\ny"}, {IdempotencyKey: strings.Repeat("x", 513)}, {IdempotencyKey: "key", ApprovalBearerToken: "approval"}, {IdempotencyKey: "key", Timeout: -1}, {IdempotencyKey: "key", Timeout: 31 * time.Second}} {
		_, err := client.ReclaimRetentionGenerationsWithOptions(context.Background(), &reclaim, options)
		requireRetentionKind(t, err, FailureInvalidRequest)
		_, err = client.DiscardFailedRetentionGenerationsWithOptions(context.Background(), &discard, options)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	_, err := client.ReclaimRetentionGenerations(context.Background(), "key", nil)
	requireRetentionKind(t, err, FailureInvalidRequest)
	_, err = client.DiscardFailedRetentionGenerations(context.Background(), "key", nil)
	requireRetentionKind(t, err, FailureInvalidRequest)
	_, err = client.PlanRetentionReclamation(context.Background(), nil)
	requireRetentionKind(t, err, FailureInvalidRequest)
	_, err = client.ReclaimRetentionGenerations(nil, "key", &reclaim)
	requireRetentionKind(t, err, FailureInvalidRequest)
	for _, edit := range []func(*RetentionReclaimRequest){func(r *RetentionReclaimRequest) { r.ExpectedCatalogRevision = 0 }, func(r *RetentionReclaimRequest) { r.MinimumRetiredCommits = 0 }, func(r *RetentionReclaimRequest) { r.Limits.MaximumCandidates = 0 }, func(r *RetentionReclaimRequest) { r.Limits.DeadlineMs = 604800001 }} {
		request := NewRetentionReclaimRequest(reclamationSet(), 1)
		edit(&request)
		_, err = client.ReclaimRetentionGenerations(context.Background(), "key", &request)
		requireRetentionKind(t, err, FailureInvalidRequest)
		_, err = json.Marshal(request)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	for _, edit := range []func(*RetentionReclamationPlanRequest){func(r *RetentionReclamationPlanRequest) { r.Operation = "other" }, func(r *RetentionReclamationPlanRequest) {
		r.Operation = RetentionDiscardFailed
		r.MinimumRetiredCommits = 2
	}, func(r *RetentionReclamationPlanRequest) { r.Limit = 0 }, func(r *RetentionReclamationPlanRequest) { r.Limit = 257 }, func(r *RetentionReclamationPlanRequest) { r.MaximumExamined = 4097 }, func(r *RetentionReclamationPlanRequest) { r.MaximumOutputBytes = 4095 }, func(r *RetentionReclamationPlanRequest) { r.MaximumOutputBytes = 131073 }, func(r *RetentionReclamationPlanRequest) { r.Limits.MaximumDeviceIOBytes = 0 }, func(r *RetentionReclamationPlanRequest) { s := ""; r.Continuation = &s }} {
		request := DefaultRetentionReclamationPlanRequest(RetentionReclaimRetired)
		edit(&request)
		_, err = client.PlanRetentionReclamation(context.Background(), &request)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	if calls != 0 {
		t.Fatal("invalid requests exchanged", calls)
	}
}

func TestRetentionReclamationCapsErrorsAndNoRetry(t *testing.T) {
	for _, plan := range []bool{true, false} {
		for _, status := range []int{200, 409} {
			cap := 8192
			if plan {
				cap = 32768
			}
			client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
				return retentionWriteHTTP([]byte(strings.Repeat("x", cap+1)), status), nil
			}), 0)
			var err error
			if plan {
				request := DefaultRetentionReclamationPlanRequest(RetentionReclaimRetired)
				_, err = client.PlanRetentionReclamation(context.Background(), &request)
			} else {
				request := NewRetentionReclaimRequest(reclamationSet(), 1)
				_, err = client.ReclaimRetentionGenerations(context.Background(), "key", &request)
			}
			requireRetentionKind(t, err, FailureResponseTooLarge)
		}
	}
	raw := []byte(`{"code":"RETENTION_BUSY","retryable":true,"message":"private/path","trace_id":"original","details":{"private":"private/path"}}`)
	for _, status := range []int{403, 409, 500, 503} {
		calls := 0
		client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { calls++; return retentionWriteHTTP(raw, status), nil }), 0)
		request := NewRetentionDiscardFailedRequest(reclamationSet(), 1)
		_, err := client.DiscardFailedRetentionGenerations(context.Background(), "original-key", &request)
		var api *APIError
		if !errors.As(err, &api) || api.Status != status || api.Code != "RETENTION_BUSY" || !api.Retryable || api.TraceID != "original" || string(api.RawBody) != string(raw) || api.Details["private"] != "private/path" || strings.Contains(api.Error(), "private/path") || calls != 1 {
			t.Fatal("error/retry changed", err)
		}
	}
	for _, mode := range []string{"timeout", "cancel", "transport"} {
		ctx, cancel := context.WithCancel(context.Background())
		calls := 0
		client := retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			if mode == "transport" {
				return nil, io.ErrUnexpectedEOF
			}
			if mode == "cancel" {
				cancel()
			}
			<-r.Context().Done()
			return nil, r.Context().Err()
		}), 0)
		request := NewRetentionReclaimRequest(reclamationSet(), 1)
		_, err := client.ReclaimRetentionGenerationsWithOptions(ctx, &request, RequestOptions{IdempotencyKey: "key", Timeout: time.Millisecond})
		cancel()
		if err == nil || calls != 1 {
			t.Fatal("unknown result retried", err, calls)
		}
	}
}
