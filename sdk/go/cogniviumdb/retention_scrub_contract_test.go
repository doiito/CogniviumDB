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

func scrubFixture(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	body, err := os.ReadFile("../../contract/v1-retention-scrub.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture map[string]json.RawMessage
	if err := json.Unmarshal(body, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func TestRetentionScrubGoldenFreshAndSnapshot(t *testing.T) {
	fixture := scrubFixture(t)
	request := DefaultRetentionScrubRequest()
	calls := 0
	client := retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		if r.Method != "POST" || r.URL.RequestURI() != "/v1/retention/generations/18446744073709551615/scrub" || r.Header.Get("Idempotency-Key") != "" || r.Header.Get("X-Approval-Token") != "" || r.GetBody != nil {
			t.Fatal("fixed non-replayable scrub route")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(retentionValue(t, body), retentionValue(t, fixture["request"])) {
			t.Fatal("default request drift")
		}
		request.Limits.MaximumCandidates = 1 // Response uses the pre-exchange scalar snapshot.
		return retentionWriteHTTP(fixture["response"], 200), nil
	}), 0)
	for _, supplied := range []*RetentionScrubRequest{&request, nil} {
		proof, err := client.ScrubRetentionGenerationWithOptions(context.Background(), math.MaxUint64, supplied, RequestOptions{Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(retentionValue(t, retentionBytes(t, proof)), retentionValue(t, fixture["response"])) {
			t.Fatal("exact full-u64 proof changed")
		}
	}
	if calls != 2 {
		t.Fatal("scrub proof cached", calls)
	}
}

func TestRetentionScrubInvalidAdmission(t *testing.T) {
	calls := 0
	client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { calls++; return nil, io.ErrUnexpectedEOF }), 0)
	invalid := func(ctx context.Context, generation uint64, request *RetentionScrubRequest, options RequestOptions) {
		_, err := client.ScrubRetentionGenerationWithOptions(ctx, generation, request, options)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	invalid(context.Background(), 0, nil, RequestOptions{})
	invalid(nil, 1, nil, RequestOptions{})
	invalid(context.Background(), 1, &RetentionScrubRequest{}, RequestOptions{})
	for _, options := range []RequestOptions{{IdempotencyKey: "key"}, {ApprovalBearerToken: "approval"}, {Timeout: -1}, {Timeout: 31 * time.Second}} {
		invalid(context.Background(), 1, nil, options)
	}
	for _, field := range []string{"MaximumCandidates", "MaximumLogicalIOBytes", "MaximumDeviceIOBytes", "MaximumMetadataOperations"} {
		request := DefaultRetentionScrubRequest()
		reflect.ValueOf(&request.Limits).Elem().FieldByName(field).SetUint(0)
		invalid(context.Background(), 1, &request, RequestOptions{})
		reflect.ValueOf(&request.Limits).Elem().FieldByName(field).SetUint(math.MaxUint64)
		if _, err := json.Marshal(request); err != nil {
			t.Fatal(err)
		}
	}
	for _, value := range []int{-1, 0, 604800001} {
		request := DefaultRetentionScrubRequest()
		request.Limits.DeadlineMs = value
		invalid(context.Background(), 1, &request, RequestOptions{})
	}
	for _, value := range []int{1, 604800000} {
		request := DefaultRetentionScrubRequest()
		request.Limits.DeadlineMs = value
		if _, err := json.Marshal(request); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 0 {
		t.Fatal("invalid admission exchanged", calls)
	}
}

func TestRetentionScrubPersistenceClosedAtomic(t *testing.T) {
	original := DefaultRetentionScrubRequest()
	original.Limits.MaximumCandidates = math.MaxUint64
	body, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	var restored RetentionScrubRequest
	if err := json.Unmarshal(body, &restored); err != nil || restored != original {
		t.Fatal("persistence changed", err)
	}
	for _, bad := range []string{"{}", "null", `{"extra":"` + strings.Repeat("x", 4097) + `"}`,
		strings.Replace(string(body), `"limits":`, `"extra":1,"limits":`, 1),
		strings.Replace(string(body), `"limits":`, `"limits":null,"limits":`, 1),
		strings.Replace(string(body), `"deadline_ms":30000`, `"deadline_ms":30000,"deadline_ms":30000`, 1),
		strings.Replace(string(body), `"deadline_ms":30000`, `"deadline_ms":30000,"deadline_\u006ds":30000`, 1),
		strings.Replace(string(body), `"deadline_ms":30000`, `"deadline_ms":604800001`, 1),
		strings.Replace(string(body), `"maximum_candidates":18446744073709551615`, `"maximum_candidates":18446744073709551616`, 1),
		strings.Replace(string(body), `"maximum_candidates":18446744073709551615`, `"maximum_candidates":1.0`, 1),
		strings.Replace(string(body), `"maximum_candidates":18446744073709551615`, `"maximum_candidates":0`, 1),
	} {
		err := json.Unmarshal([]byte(bad), &restored)
		requireRetentionKind(t, err, FailureInvalidRequest)
		if restored != original {
			t.Fatal("failed decode mutated receiver")
		}
	}
}

func TestRetentionScrubClosedProof(t *testing.T) {
	fixture := scrubFixture(t)
	for _, field := range []string{"generation", "base_seq", "catalog_revision", "checked_artifacts", "checked_dependencies", "checked_pages", "checked_bytes", "examined_candidates", "logical_io_bytes", "device_read_bytes", "device_write_bytes", "device_metadata_operations"} {
		for _, replacement := range []any{nil, true, "1", int64(-1), 1.5} {
			item := retentionValue(t, fixture["response"]).(map[string]any)
			item[field] = replacement
			_, err := parseRetentionScrub(retentionBytes(t, item), math.MaxUint64, DefaultRetentionInspectionLimits())
			requireRetentionKind(t, err, FailureProtocol)
		}
	}
	for field, replacement := range map[string]any{"generation": uint64(1), "state": "building", "scope": "whole_database", "full_artifact": false, "checked_artifacts": uint64(0), "device_write_bytes": uint64(1), "extra": true, "examined_candidates": uint64(10000001), "logical_io_bytes": uint64(137438953473), "device_read_bytes": uint64(274877906945), "device_metadata_operations": uint64(1000001)} {
		item := retentionValue(t, fixture["response"]).(map[string]any)
		item[field] = replacement
		_, err := parseRetentionScrub(retentionBytes(t, item), math.MaxUint64, DefaultRetentionInspectionLimits())
		requireRetentionKind(t, err, FailureProtocol)
	}
	for field := range retentionValue(t, fixture["response"]).(map[string]any) {
		item := retentionValue(t, fixture["response"]).(map[string]any)
		delete(item, field)
		_, err := parseRetentionScrub(retentionBytes(t, item), math.MaxUint64, DefaultRetentionInspectionLimits())
		requireRetentionKind(t, err, FailureProtocol)
	}
	compact := string(retentionBytes(t, retentionValue(t, fixture["response"])))
	for _, bad := range []string{`{"generation":1,` + compact[1:], `{"generatio\u006e":1,` + compact[1:], strings.Replace(compact, `"base_seq":18446744073709551615`, `"base_seq":18446744073709551616`, 1), strings.Replace(compact, `"base_seq":18446744073709551615`, `"base_seq":1e0`, 1), strings.Repeat(" ", 2049)} {
		_, err := parseRetentionScrub([]byte(bad), math.MaxUint64, DefaultRetentionInspectionLimits())
		requireRetentionKind(t, err, FailureProtocol)
	}
	for _, state := range []string{"ready", "active", "retired"} {
		item := retentionValue(t, fixture["response"]).(map[string]any)
		item["state"] = state
		item["checked_pages"] = uint64(0)
		item["checked_bytes"] = uint64(math.MaxUint64) // No invented cross-counter relation.
		if _, err := parseRetentionScrub(retentionBytes(t, item), math.MaxUint64, DefaultRetentionInspectionLimits()); err != nil {
			t.Fatal(err)
		}
	}
}

func TestRetentionScrubCaps(t *testing.T) {
	fixture := scrubFixture(t)
	for _, status := range []int{200, 409} {
		client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
			return retentionWriteHTTP([]byte(strings.Repeat("x", 4097)), status), nil
		}), 0)
		_, err := client.ScrubRetentionGeneration(context.Background(), math.MaxUint64, nil)
		requireRetentionKind(t, err, FailureResponseTooLarge)
	}
	client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { return retentionWriteHTTP(fixture["response"], 200), nil }), 32)
	_, err := client.ScrubRetentionGeneration(context.Background(), math.MaxUint64, nil)
	requireRetentionKind(t, err, FailureResponseTooLarge)
	calls := 0
	client, err = NewClient(Config{BaseURL: "https://example.invalid", BearerToken: "contract-token", MaxRequestBytes: 1, Transport: roundTripFunc(func(*http.Request) (*http.Response, error) { calls++; return nil, io.ErrUnexpectedEOF })})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.ScrubRetentionGeneration(context.Background(), 1, nil)
	requireRetentionKind(t, err, FailureRequestTooLarge)
	if calls != 0 {
		t.Fatal("request cap bypass")
	}
}

func TestRetentionScrubOriginalErrors(t *testing.T) {
	raw := []byte(`{"code":"RETENTION_CORRUPT","retryable":false,"message":"private/path/token","trace_id":"scrub-trace","details":{"private":"private/path/token"}}`)
	for _, status := range []int{403, 409, 500, 503} {
		calls := 0
		client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { calls++; return retentionWriteHTTP(raw, status), nil }), 0)
		_, err := client.ScrubRetentionGeneration(context.Background(), 1, nil)
		var api *APIError
		if !errors.As(err, &api) || api.Status != status || api.Code != "RETENTION_CORRUPT" || api.Retryable || api.TraceID != "scrub-trace" || string(api.RawBody) != string(raw) || api.Details["private"] != "private/path/token" || strings.Contains(api.Error(), "private/path/token") || calls != 1 {
			t.Fatal("original error changed", err)
		}
	}
}

func TestRetentionScrubTimeoutCancellationOneAttempt(t *testing.T) {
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
		_, err := client.ScrubRetentionGenerationWithOptions(ctx, 1, nil, RequestOptions{Timeout: time.Millisecond})
		cancel()
		if mode == "cancel" {
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		} else if mode == "timeout" {
			requireRetentionKind(t, err, FailureTimeout)
		} else {
			requireRetentionKind(t, err, FailureTransport)
		}
		if calls != 1 {
			t.Fatal("retried fresh check", calls)
		}
	}
}
