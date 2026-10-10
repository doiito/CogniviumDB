package cogniviumdb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"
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
	if _, err := decodeExactJSON([]byte(`{"pair":"\ud83d\ude00","literal":"\\ud800"}`)); err != nil {
		t.Fatal(err)
	}
}

func retentionWriteFixture(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	body, err := os.ReadFile("../../contract/v1-retention-write.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture map[string]json.RawMessage
	if err := json.Unmarshal(body, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}
func retentionWriteHTTP(body []byte, status int) *http.Response {
	header := http.Header{}
	header.Set(ProtocolVersionHeader, "1")
	header.Set("Content-Type", "application/json")
	return &http.Response{StatusCode: status, ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(string(body))), Header: header}
}
func TestRetentionWriteGoldenWireAndOriginalOptions(t *testing.T) {
	fixture := retentionWriteFixture(t)
	var endpoints []struct {
		Path string `json:"path"`
	}
	if err := json.Unmarshal(fixture["endpoints"], &endpoints); err != nil {
		t.Fatal(err)
	}
	raw := " {\"version\":1, \"weight\":0.25, \"id\":18446744073709551615,\"id\":2} "
	for index, state := range []RetentionLifecycleState{RetentionBuilding, RetentionReady, RetentionFailed} {
		t.Run(string(state), func(t *testing.T) {
			calls := 0
			client := retentionTestClient(t, roundTripFunc(func(request *http.Request) (*http.Response, error) {
				calls++
				if request.Method != "POST" || request.URL.RequestURI() != endpoints[index].Path || request.Header.Get("Idempotency-Key") != "stable-key" || request.GetBody != nil {
					t.Fatal("fixed route/key/non-replayable contract")
				}
				body, err := io.ReadAll(request.Body)
				if err != nil {
					t.Fatal(err)
				}
				if index == 0 && !strings.Contains(string(body), `"options":`+raw) {
					t.Fatal("original provider options rewritten")
				}
				if index == 1 {
					m := retentionValue(t, body).(map[string]any)
					if len(m) != 9 || m["maximum_external_scratch_bytes"] != uint64(0) || m["deadline_ms"] != uint64(3600000) {
						t.Fatal("finite build defaults/scratch")
					}
				}
				return retentionWriteHTTP(fixture[string(state)], 200), nil
			}), 0)
			var receipt *RetentionWriteResponse
			var err error
			switch index {
			case 0:
				request := DefaultRetentionRegisterRequest("retention.paged", raw)
				receipt, err = client.RegisterRetentionGeneration(context.Background(), "stable-key", &request)
			case 1:
				request := DefaultRetentionBuildRequest()
				request.MaximumExternalScratchBytes = 0
				receipt, err = client.BuildRetentionGenerationWithOptions(context.Background(), math.MaxUint64, &request, RequestOptions{IdempotencyKey: "stable-key", Timeout: time.Second})
			case 2:
				request := DefaultRetentionFailRequest("BUILD_FAILED")
				receipt, err = client.FailRetentionGeneration(context.Background(), math.MaxUint64, "stable-key", &request)
			}
			if err != nil || receipt.Generation != math.MaxUint64 || receipt.CommitSeq != math.MaxUint64 || receipt.State != state || !receipt.IdempotentReplay || calls != 1 {
				t.Fatalf("original exact receipt %+v %v calls=%d", receipt, err, calls)
			}
		})
	}
}
func TestRetentionWriteLimitsAndRawBounds(t *testing.T) {
	for _, field := range []string{"MaximumWorkspaceBytes", "MaximumExternalScratchBytes", "MaximumCombinedDeviceBytes", "MaximumOperationMemoryBytes", "MaximumCandidates", "MaximumLogicalIOBytes", "MaximumDeviceIOBytes", "MaximumMetadataOperations"} {
		t.Run(field, func(t *testing.T) {
			request := DefaultRetentionBuildRequest()
			reflect.ValueOf(&request).Elem().FieldByName(field).SetUint(math.MaxUint64)
			if _, err := buildRetentionCommand(&request); err != nil {
				t.Fatal(err)
			}
			reflect.ValueOf(&request).Elem().FieldByName(field).SetUint(0)
			_, err := buildRetentionCommand(&request)
			if field == "MaximumExternalScratchBytes" {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				requireRetentionKind(t, err, FailureInvalidRequest)
			}
		})
	}
	for _, deadline := range []int{-1, 0, 604800001} {
		request := DefaultRetentionBuildRequest()
		request.DeadlineMs = deadline
		_, err := buildRetentionCommand(&request)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	for _, deadline := range []int{1, 604800000} {
		request := DefaultRetentionBuildRequest()
		request.DeadlineMs = deadline
		if _, err := buildRetentionCommand(&request); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := buildRetentionCommand(nil); err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`{"x":"` + strings.Repeat("x", 65528) + `"}`, `{"x":` + strings.Repeat("[", 127) + "0" + strings.Repeat("]", 127) + "}", `{"x":"\ud800","x":1e99999}`} {
		if err := rawRetentionOptions(raw); err != nil {
			t.Fatal(err)
		}
	}
	for _, raw := range []string{"", "[]", "{}{}", "{", `{"x":NaN}`, `{"x":01}`, `{"x":"\uＦＦＦＦ"}`, "{\"x\":\"\xff\"}", strings.Repeat("x", 65537), `{"x":` + strings.Repeat("[", 128) + "0" + strings.Repeat("]", 128) + "}"} {
		requireRetentionKind(t, rawRetentionOptions(raw), FailureInvalidRequest)
	}
	request := DefaultRetentionRegisterRequest("retention.paged", "secret-options")
	if strings.Contains(fmt.Sprintf("%v %#v", request, &request), "secret-options") {
		t.Fatal("provider options leaked")
	}
}
func TestRetentionWriteInvalidRequestsNeverSend(t *testing.T) {
	calls := 0
	client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { calls++; return nil, errors.New("must not send") }), 0)
	register := DefaultRetentionRegisterRequest("retention.paged", "{}")
	fail := DefaultRetentionFailRequest("BUILD_FAILED")
	for _, key := range []string{"", " key", "key ", "bad\n", "中文", strings.Repeat("k", 513)} {
		_, err := client.BuildRetentionGeneration(context.Background(), 1, key, nil)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	for _, options := range []RequestOptions{{IdempotencyKey: "key", Timeout: -1}, {IdempotencyKey: "key", Timeout: time.Minute}, {IdempotencyKey: "key", ApprovalBearerToken: "approval-token"}} {
		_, err := client.RegisterRetentionGenerationWithOptions(context.Background(), &register, options)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	_, err := client.RegisterRetentionGeneration(nil, "key", &register)
	requireRetentionKind(t, err, FailureInvalidRequest)
	_, err = client.RegisterRetentionGeneration(context.Background(), "key", nil)
	requireRetentionKind(t, err, FailureInvalidRequest)
	_, err = client.FailRetentionGeneration(context.Background(), 1, "key", nil)
	requireRetentionKind(t, err, FailureInvalidRequest)
	_, err = client.BuildRetentionGeneration(context.Background(), 0, "key", nil)
	requireRetentionKind(t, err, FailureInvalidRequest)
	_, err = client.FailRetentionGeneration(context.Background(), 0, "key", &fail)
	requireRetentionKind(t, err, FailureInvalidRequest)
	for _, provider := range []string{"", "../path", "中文", strings.Repeat("x", 129)} {
		request := DefaultRetentionRegisterRequest(provider, "{}")
		_, err := client.RegisterRetentionGeneration(context.Background(), "key", &request)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	for _, code := range []string{"", "bad", "1BAD", "BAD\n", strings.Repeat("X", 65)} {
		request := DefaultRetentionFailRequest(code)
		_, err := client.FailRetentionGeneration(context.Background(), 1, "key", &request)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	for _, deadline := range []int{-1, 0, 30001} {
		register.DeadlineMs = deadline
		_, err := client.RegisterRetentionGeneration(context.Background(), "key", &register)
		requireRetentionKind(t, err, FailureInvalidRequest)
		fail.DeadlineMs = deadline
		_, err = client.FailRetentionGeneration(context.Background(), 1, "key", &fail)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	if calls != 0 {
		t.Fatalf("invalid commands sent %d", calls)
	}
}
func TestRetentionWriteReceiptsFailClosed(t *testing.T) {
	fixture := retentionWriteFixture(t)
	for name, value := range map[string]any{"generation": uint64(1), "commit_seq": uint64(0), "trace_id": " bad", "state": "building", "idempotent_replay": uint64(1), "unknown": true} {
		t.Run(name, func(t *testing.T) {
			m := retentionValue(t, fixture["ready"]).(map[string]any)
			m[name] = value
			_, err := parseRetentionReceipt(retentionBytes(t, m), RetentionReady, math.MaxUint64)
			requireRetentionKind(t, err, FailureProtocol)
		})
	}
	for name, bad := range map[string]string{"duplicate": `"commit_seq":1,`, "float": `"commit_seq":1.0,`, "overflow": `"commit_seq":18446744073709551616,`, "negative": `"commit_seq":-1,`} {
		t.Run(name, func(t *testing.T) {
			body := "{" + bad + strings.TrimPrefix(string(fixture["ready"]), "{")
			_, err := parseRetentionReceipt([]byte(body), RetentionReady, math.MaxUint64)
			requireRetentionKind(t, err, FailureProtocol)
		})
	}
	for _, trace := range []string{"", strings.Repeat("x", 129), "bad\n", "\u00a0trace", "trace\u0085"} {
		m := retentionValue(t, fixture["ready"]).(map[string]any)
		m["trace_id"] = trace
		_, err := parseRetentionReceipt(retentionBytes(t, m), RetentionReady, math.MaxUint64)
		requireRetentionKind(t, err, FailureProtocol)
	}
	for _, bad := range []string{`"\ud800"`, `"\udc00"`, `"\uＦＦＦＦ"`} {
		body := strings.Replace(string(fixture["ready"]), `"retention-write-trace"`, bad, 1)
		_, err := parseRetentionReceipt([]byte(body), RetentionReady, math.MaxUint64)
		requireRetentionKind(t, err, FailureProtocol)
	}
	_, err := parseRetentionReceipt(append([]byte(strings.Repeat(" ", 2049)), fixture["ready"]...), RetentionReady, math.MaxUint64)
	requireRetentionKind(t, err, FailureProtocol)
}
func TestRetentionWriteProgressPreservesOriginalError(t *testing.T) {
	fixture := retentionWriteFixture(t)
	failure := &APIError{Status: 503, Code: "IO_OPERATION_LIMIT", Retryable: true, TraceID: "original", RawBody: []byte("original"), Details: map[string]string{"retention_build_progress_v1": string(fixture["progress"])}}
	progress, err := failure.RetentionBuildProgress()
	if err != nil || progress.RecoveredPublicationBytes != math.MaxUint64 || progress.IO.CompletedReadBytes != math.MaxUint64 || *progress.RemainingLogicalIOBytes != math.MaxUint64 {
		t.Fatalf("progress %+v %v", progress, err)
	}
	progress.IO.CompletedReadBytes = 0
	copy, err := failure.RetentionBuildProgress()
	if err != nil || copy.IO.CompletedReadBytes != math.MaxUint64 {
		t.Fatal("shared mutable observations")
	}
	for _, raw := range []string{"", "{}", strings.Repeat("x", 2049), strings.Replace(string(fixture["progress"]), `"version": 1`, `"version": 2`, 1), strings.Replace(string(fixture["progress"]), `"io": {`, `"io": {"unknown":0,`, 1)} {
		failure.Details["retention_build_progress_v1"] = raw
		_, err := failure.RetentionBuildProgress()
		requireRetentionKind(t, err, FailureProtocol)
		if failure.Code != "IO_OPERATION_LIMIT" || failure.TraceID != "original" || string(failure.RawBody) != "original" || !failure.Retryable {
			t.Fatal("original error changed")
		}
	}
	delete(failure.Details, "retention_build_progress_v1")
	progress, err = failure.RetentionBuildProgress()
	if err != nil || progress != nil {
		t.Fatal("missing is not unavailable")
	}
}
func TestRetentionWriteCapsAndUnknownOutcome(t *testing.T) {
	for _, declared := range []bool{false, true} {
		t.Run(fmt.Sprint(declared), func(t *testing.T) {
			body := &retentionCountingBody{Reader: strings.NewReader(strings.Repeat("x", 10000))}
			client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
				response := retentionWriteHTTP(nil, 200)
				response.Body = body
				response.ContentLength = -1
				if declared {
					response.ContentLength = 10000
				}
				return response, nil
			}), 0)
			_, err := client.BuildRetentionGeneration(context.Background(), 1, "key", nil)
			requireRetentionKind(t, err, FailureResponseTooLarge)
			expected := 4097
			if declared {
				expected = 0
			}
			if body.consumed != expected || !body.closed {
				t.Fatal("operation cap bypassed")
			}
		})
	}
	calls := 0
	client := retentionTestClient(t, roundTripFunc(func(request *http.Request) (*http.Response, error) {
		calls++
		<-request.Context().Done()
		return nil, request.Context().Err()
	}), 0)
	_, err := client.BuildRetentionGenerationWithOptions(context.Background(), 1, nil, RequestOptions{IdempotencyKey: "key", Timeout: time.Millisecond})
	requireRetentionKind(t, err, FailureTimeout)
	if calls != 1 {
		t.Fatal("hidden timeout retry")
	}
	client.config.maxRequestBytes = 1
	_, err = client.BuildRetentionGeneration(context.Background(), 1, "key", nil)
	requireRetentionKind(t, err, FailureRequestTooLarge)
	if calls != 1 {
		t.Fatal("small request cap bypassed")
	}
	fixture := retentionWriteFixture(t)
	client = retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { return retentionWriteHTTP(fixture["ready"], 200), nil }), 64)
	_, err = client.BuildRetentionGeneration(context.Background(), math.MaxUint64, "key", nil)
	requireRetentionKind(t, err, FailureResponseTooLarge)
}
