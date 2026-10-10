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

func TestRetentionSwitchSurface(t *testing.T) {
	for _, name := range []string{"ActivateRetentionGeneration", "ActivateRetentionGenerationWithOptions", "RollbackRetentionGeneration", "RollbackRetentionGenerationWithOptions"} {
		if _, ok := reflect.TypeOf((*Client)(nil)).MethodByName(name); !ok {
			t.Fatalf("missing explicit switch method %s", name)
		}
	}
}

func TestRetentionSwitchPersistencePreservesExplicitCAS(t *testing.T) {
	request := switchTestRequest()
	body, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	wire := retentionValue(t, body).(map[string]any)
	if wire["expected_active"] != uint64(math.MaxUint64-1) || len(wire) != 2 {
		t.Fatalf("saved request silently lost explicit CAS: %s", body)
	}
}

func TestRetentionSwitchPersistenceRejectsAmbiguityAndIsAtomic(t *testing.T) {
	for _, first := range []bool{false, true} {
		t.Run(fmt.Sprint(first), func(t *testing.T) {
			original := switchTestRequest()
			if first {
				original = NewRetentionSwitchRequest(nil)
			}
			encoded, err := json.Marshal(original)
			if err != nil {
				t.Fatal(err)
			}
			var restored RetentionSwitchRequest
			if err := json.Unmarshal(encoded, &restored); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(restored, original) {
				t.Fatal("persisted CAS/limits changed")
			}
			for index, bad := range []string{
				"{}", "null", `{"extra":"` + strings.Repeat("x", 4097) + `"}`,
				strings.Replace(string(encoded), `"expected_active":`, `"extra":1,"expected_active":`, 1),
				strings.Replace(string(encoded), `"expected_active":`, `"expected_active":null,"expected_active":`, 1),
				strings.Replace(string(encoded), `"deadline_ms":30000`, `"deadline_ms":30000,"deadline_ms":30000`, 1),
				strings.Replace(string(encoded), `"deadline_ms":30000`, `"deadline_ms":18446744073709551615`, 1),
				strings.Replace(string(encoded), `"maximum_tail_commits":64`, `"maximum_tail_commits":65`, 1),
				strings.Replace(string(encoded), `"maximum_candidates":10000000`, `"maximum_candidates":0`, 1),
				strings.Replace(string(encoded), `"maximum_candidates":10000000`, `"maximum_candidates":1.0`, 1),
				strings.Replace(string(encoded), `"maximum_candidates":10000000`, `"maximum_candidates":18446744073709551616`, 1),
				strings.Replace(string(encoded), `"maximum_candidates":10000000`, `"maximum_candidates":-1`, 1),
			} {
				t.Run(fmt.Sprint(index), func(t *testing.T) {
					err := json.Unmarshal([]byte(bad), &restored)
					requireRetentionKind(t, err, FailureInvalidRequest)
					if !reflect.DeepEqual(restored, original) {
						t.Fatal("failed parse changed saved CAS")
					}
				})
			}
		})
	}
	for _, zero := range []RetentionSwitchRequest{{}, {Limits: DefaultRetentionSwitchLimits()}} {
		_, err := json.Marshal(zero)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
}

func retentionSwitchFixture(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	data, err := os.ReadFile("../../contract/v1-retention-switch.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture map[string]json.RawMessage
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}
func switchTestRequest() RetentionSwitchRequest {
	previous := uint64(math.MaxUint64 - 1)
	return NewRetentionSwitchRequest(&previous)
}
func switchTestCall(client *Client, rollback bool, ctx context.Context, target uint64, request *RetentionSwitchRequest, options RequestOptions) (*RetentionWriteResponse, error) {
	if rollback {
		return client.RollbackRetentionGenerationWithOptions(ctx, target, request, options)
	}
	return client.ActivateRetentionGenerationWithOptions(ctx, target, request, options)
}
func TestRetentionSwitchGoldenAndExplicitNull(t *testing.T) {
	fixture := retentionSwitchFixture(t)
	for _, operation := range []string{"activate", "rollback"} {
		t.Run(operation, func(t *testing.T) {
			calls := 0
			request := switchTestRequest()
			client := retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if r.Method != "POST" || r.URL.RequestURI() != fmt.Sprintf("/v1/retention/generations/%d/%s", uint64(math.MaxUint64), operation) || r.Header.Get("Idempotency-Key") != "original" || r.GetBody != nil {
					t.Fatal("fixed route/key/non-replayable contract")
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Fatal(err)
				}
				wire := retentionValue(t, body).(map[string]any)
				if len(wire) != 2 || wire["expected_active"] != uint64(math.MaxUint64-1) || !reflect.DeepEqual(wire["limits"], retentionValue(t, fixture["defaults"])) {
					t.Fatal("exact defaults/CAS")
				}
				request.Limits.MaximumCandidates = 1 // Wire was already snapshotted.
				return retentionWriteHTTP(fixture["active"], 200), nil
			}), 0)
			receipt, err := switchTestCall(client, operation == "rollback", context.Background(), math.MaxUint64, &request, RequestOptions{IdempotencyKey: "original"})
			if err != nil || receipt.Generation != math.MaxUint64 || receipt.CommitSeq != math.MaxUint64 || receipt.State != RetentionActive || !receipt.IdempotentReplay || receipt.TraceID != "original-switch-trace" || calls != 1 {
				t.Fatalf("original receipt %+v %v", receipt, err)
			}
		})
	}
	t.Run("explicit-null", func(t *testing.T) {
		request := NewRetentionSwitchRequest(nil)
		body, err := switchRetentionCommand(1, &request, false)
		if err != nil || retentionValue(t, body).(map[string]any)["expected_active"] != nil {
			t.Fatal("explicit null lost", err)
		}
		_, err = switchRetentionCommand(1, &request, true)
		requireRetentionKind(t, err, FailureInvalidRequest)
	})
}
func TestRetentionSwitchCASCopiesAndZeroValueRejection(t *testing.T) {
	value := uint64(7)
	request := NewRetentionSwitchRequest(&value)
	value = 8
	copyOfCAS := request.ExpectedActive()
	*copyOfCAS = 9
	if *request.ExpectedActive() != 7 {
		t.Fatal("CAS alias escaped")
	}
	for _, request := range []*RetentionSwitchRequest{nil, {}, {Limits: DefaultRetentionSwitchLimits()}} {
		_, err := switchRetentionCommand(1, request, false)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
}
func TestRetentionSwitchInvalidAdmissionAndLimits(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run(fmt.Sprint(rollback), func(t *testing.T) {
			calls := 0
			client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { calls++; return nil, errors.New("unexpected network") }), 0)
			request := switchTestRequest()
			invalid := func(target uint64, request *RetentionSwitchRequest, options RequestOptions, ctx context.Context) {
				_, err := switchTestCall(client, rollback, ctx, target, request, options)
				requireRetentionKind(t, err, FailureInvalidRequest)
			}
			good := RequestOptions{IdempotencyKey: "key"}
			invalid(0, &request, good, context.Background())
			invalid(1, nil, good, context.Background())
			invalid(1, &RetentionSwitchRequest{}, good, context.Background())
			invalid(1, &request, good, nil)
			for _, value := range []uint64{0, math.MaxUint64} {
				bad := NewRetentionSwitchRequest(&value)
				invalid(math.MaxUint64, &bad, good, context.Background())
			}
			for _, key := range []string{"", " key", "key ", "bad\n", "密钥", strings.Repeat("x", 513)} {
				invalid(1, &request, RequestOptions{IdempotencyKey: key}, context.Background())
			}
			for _, options := range []RequestOptions{{IdempotencyKey: "key", Timeout: -1}, {IdempotencyKey: "key", Timeout: 31 * time.Second}, {IdempotencyKey: "key", ApprovalBearerToken: "approval"}} {
				invalid(1, &request, options, context.Background())
			}
			for _, field := range []string{"MaximumCandidates", "MaximumLogicalIOBytes", "MaximumDeviceIOBytes", "MaximumMetadataOperations"} {
				t.Run(field, func(t *testing.T) {
					bad := switchTestRequest()
					reflect.ValueOf(&bad.Limits).Elem().FieldByName(field).SetUint(0)
					invalid(1, &bad, good, context.Background())
					reflect.ValueOf(&bad.Limits).Elem().FieldByName(field).SetUint(math.MaxUint64)
					if _, err := switchRetentionCommand(1, &bad, rollback); err != nil {
						t.Fatal(err)
					}
				})
			}
			for _, field := range []string{"DeadlineMs", "MaximumTailCommits"} {
				t.Run(field, func(t *testing.T) {
					maximum := int64(604800000)
					if field == "MaximumTailCommits" {
						maximum = 64
					}
					for _, value := range []int64{-1, 0, maximum + 1} {
						bad := switchTestRequest()
						reflect.ValueOf(&bad.Limits).Elem().FieldByName(field).SetInt(value)
						invalid(1, &bad, good, context.Background())
					}
					for _, value := range []int64{1, maximum} {
						valid := switchTestRequest()
						reflect.ValueOf(&valid.Limits).Elem().FieldByName(field).SetInt(value)
						if _, err := switchRetentionCommand(1, &valid, rollback); err != nil {
							t.Fatal(err)
						}
					}
				})
			}
			if calls != 0 {
				t.Fatal("invalid calls sent", calls)
			}
		})
	}
}
func TestRetentionSwitchReceiptAndTransportCaps(t *testing.T) {
	fixture := retentionSwitchFixture(t)
	for _, rollback := range []bool{false, true} {
		t.Run(fmt.Sprint(rollback), func(t *testing.T) {
			for name, value := range map[string]any{"generation": uint64(1), "commit_seq": uint64(0), "state": "retired", "trace_id": " bad", "idempotent_replay": 1, "extra": true} {
				t.Run(name, func(t *testing.T) {
					item := retentionValue(t, fixture["active"]).(map[string]any)
					item[name] = value
					client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
						return retentionWriteHTTP(retentionBytes(t, item), 200), nil
					}), 0)
					request := switchTestRequest()
					_, err := switchTestCall(client, rollback, context.Background(), math.MaxUint64, &request, RequestOptions{IdempotencyKey: "key"})
					requireRetentionKind(t, err, FailureProtocol)
				})
			}
			for name, body := range map[string]string{"duplicate": "{\"generation\":1," + strings.TrimPrefix(string(fixture["active"]), "{"), "overflow": strings.Replace(string(fixture["active"]), `"commit_seq": 18446744073709551615`, `"commit_seq": 18446744073709551616`, 1), "float": `{"generation":1.0}`, "unicode": `{"trace_id":"\ud800"}`, "receipt-cap": strings.Repeat(" ", 2049)} {
				t.Run(name, func(t *testing.T) {
					_, err := parseRetentionReceipt([]byte(body), RetentionActive, math.MaxUint64)
					requireRetentionKind(t, err, FailureProtocol)
				})
			}
			for _, status := range []int{200, 409} {
				t.Run(fmt.Sprintf("response-cap-%d", status), func(t *testing.T) {
					client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
						return retentionWriteHTTP([]byte(strings.Repeat("x", 4097)), status), nil
					}), 0)
					request := switchTestRequest()
					_, err := switchTestCall(client, rollback, context.Background(), math.MaxUint64, &request, RequestOptions{IdempotencyKey: "key"})
					requireRetentionKind(t, err, FailureResponseTooLarge)
				})
			}
			t.Run("smaller-config-cap", func(t *testing.T) {
				client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { return retentionWriteHTTP(fixture["active"], 200), nil }), 32)
				request := switchTestRequest()
				_, err := switchTestCall(client, rollback, context.Background(), math.MaxUint64, &request, RequestOptions{IdempotencyKey: "key"})
				requireRetentionKind(t, err, FailureResponseTooLarge)
			})
		})
	}
}
func TestRetentionSwitchErrorAndUnknownOutcome(t *testing.T) {
	fixture := retentionSwitchFixture(t)
	for _, rollback := range []bool{false, true} {
		t.Run(fmt.Sprint(rollback), func(t *testing.T) {
			calls := 0
			client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
				calls++
				return retentionWriteHTTP(fixture["error"], 409), nil
			}), 0)
			request := switchTestRequest()
			_, err := switchTestCall(client, rollback, context.Background(), math.MaxUint64, &request, RequestOptions{IdempotencyKey: "key"})
			var api *APIError
			if !errors.As(err, &api) || api.Status != 409 || api.Code != "RETENTION_SWITCH_CAS" || api.TraceID != "switch-error-trace" || api.Retryable || string(api.RawBody) != string(fixture["error"]) || api.Details["private"] != "credential/path/private" || strings.Contains(api.Error(), "credential/path/private") {
				t.Fatalf("original error changed %v", err)
			}
			progress, err := api.RetentionBuildProgress()
			if progress != nil || err != nil || calls != 1 {
				t.Fatal("fake progress/retry")
			}
			for _, timeout := range []bool{false, true} {
				t.Run(fmt.Sprint(timeout), func(t *testing.T) {
					calls := 0
					client := retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
						calls++
						if r.GetBody != nil || r.Header.Get("Idempotency-Key") != "original" {
							t.Fatal("key/replay drift")
						}
						if timeout {
							<-r.Context().Done()
							return nil, r.Context().Err()
						}
						return nil, io.ErrUnexpectedEOF
					}), 0)
					_, err := switchTestCall(client, rollback, context.Background(), math.MaxUint64, &request, RequestOptions{IdempotencyKey: "original", Timeout: time.Millisecond})
					kind := FailureTransport
					if timeout {
						kind = FailureTimeout
					}
					requireRetentionKind(t, err, kind)
					if calls != 1 {
						t.Fatal("uncertain switch retried", calls)
					}
				})
			}
		})
	}
}

func TestRetentionSwitchRequestCapAndCancellation(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run(fmt.Sprint(rollback), func(t *testing.T) {
			calls := 0
			transport := roundTripFunc(func(*http.Request) (*http.Response, error) { calls++; return nil, errors.New("must not send") })
			client, err := NewClient(Config{BaseURL: "https://example.invalid", BearerToken: "contract-token", Transport: transport, MaxRequestBytes: 1})
			if err != nil {
				t.Fatal(err)
			}
			request := switchTestRequest()
			_, err = switchTestCall(client, rollback, context.Background(), math.MaxUint64, &request, RequestOptions{IdempotencyKey: "key"})
			requireRetentionKind(t, err, FailureRequestTooLarge)
			if calls != 0 {
				t.Fatal("request cap bypass")
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			client = retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				cancel()
				<-r.Context().Done()
				return nil, r.Context().Err()
			}), 0)
			_, err = switchTestCall(client, rollback, ctx, math.MaxUint64, &request, RequestOptions{IdempotencyKey: "key"})
			if !errors.Is(err, context.Canceled) || calls != 1 {
				t.Fatal("cancellation lost or retried", err, calls)
			}
		})
	}
}
