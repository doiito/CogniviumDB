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

const catchToken = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func catchFixture(t *testing.T) map[string]json.RawMessage {
	t.Helper()
	body, err := os.ReadFile("../../contract/v1-retention-catch-up.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture map[string]json.RawMessage
	if err := json.Unmarshal(body, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}
func catchCall(client *Client, ctx context.Context, action int, options RequestOptions) (any, error) {
	request := NewRetentionCatchUpRequest(math.MaxUint64)
	session := RetentionCatchUpSessionRequest{Session: catchToken}
	var expected *uint64
	if action == 4 {
		value := uint64(1)
		expected = &value
	}
	switchRequest := NewRetentionCatchUpSessionSwitchRequest(catchToken, expected)
	switch action {
	case 0:
		return client.CatchUpRetentionGenerationWithOptions(ctx, &request, options)
	case 1:
		return client.RetentionCatchUpStatusWithOptions(ctx, &session, options)
	case 2:
		return client.AdvanceRetentionCatchUpSessionWithOptions(ctx, &session, options)
	case 3:
		return client.ActivateRetentionCatchUpSessionWithOptions(ctx, &switchRequest, options)
	case 4:
		return client.RollbackRetentionCatchUpSessionWithOptions(ctx, &switchRequest, options)
	case 5:
		return client.RefreshRetentionCatchUpSessionWithOptions(ctx, &session, options)
	default:
		return client.CancelRetentionCatchUpSessionWithOptions(ctx, &session, options)
	}
}
func catchReply(t *testing.T, action int) []byte {
	fixture := catchFixture(t)
	if action == 3 || action == 4 {
		return fixture["write_response"]
	}
	if action == 6 {
		return fixture["cancel_response"]
	}
	if action == 5 {
		item := retentionValue(t, fixture["session_response"]).(map[string]any)["observation"].(map[string]any)
		item["state"] = "active"
		return retentionBytes(t, item)
	}
	return fixture["session_response"]
}
func TestRetentionCatchUpSevenGolden(t *testing.T) {
	fixture := catchFixture(t)
	for action, suffix := range []string{"", "/status", "/advance", "/activate", "/rollback", "/refresh", "/cancel"} {
		t.Run(fmt.Sprint(action), func(t *testing.T) {
			calls := 0
			client := retentionTestClient(t, roundTripFunc(func(request *http.Request) (*http.Response, error) {
				calls++
				key := ""
				if action == 3 || action == 4 {
					key = "stable-key"
				}
				if request.Method != "POST" || request.URL.RequestURI() != "/v1/retention/catch-up"+suffix || request.GetBody != nil ||
					request.Header.Get("Idempotency-Key") != key || request.Header.Get("X-Cognivium-Approval-Authorization") != "" {
					t.Fatal("route or replay drift")
				}
				body, err := io.ReadAll(request.Body)
				if err != nil {
					t.Fatal(err)
				}
				name := "session_request"
				if action == 0 {
					name = "prepare_request"
				}
				if action == 3 {
					name = "activate_request"
				}
				if action == 4 {
					name = "rollback_request"
				}
				if !reflect.DeepEqual(retentionValue(t, body), retentionValue(t, fixture[name])) {
					t.Fatal("body drift")
				}
				return retentionWriteHTTP(catchReply(t, action), 200), nil
			}), 0)
			options := RequestOptions{Timeout: time.Second}
			if action == 3 || action == 4 {
				options.IdempotencyKey = "stable-key"
			}
			value, err := catchCall(client, context.Background(), action, options)
			if err != nil {
				t.Fatal(err)
			}
			if receipt, ok := value.(*RetentionWriteResponse); ok {
				value = map[string]any{"generation": receipt.Generation, "state": receipt.State, "commit_seq": receipt.CommitSeq,
					"trace_id": receipt.TraceID, "idempotent_replay": receipt.IdempotentReplay}
			}
			if !reflect.DeepEqual(retentionValue(t, retentionBytes(t, value)), retentionValue(t, catchReply(t, action))) || calls != 1 {
				t.Fatal("result or one attempt drift")
			}
		})
	}
}
func TestRetentionCatchUpExplicitCASAndSnapshot(t *testing.T) {
	expected := uint64(1)
	request := NewRetentionCatchUpSessionSwitchRequest(catchToken, &expected)
	expected = 2
	*request.ExpectedActive() = 3
	if *request.ExpectedActive() != 1 {
		t.Fatal("CAS alias")
	}
	prepare := NewRetentionCatchUpRequest(math.MaxUint64)
	client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
		prepare.Generation = 1
		prepare.Limits.MaximumCandidates = 0
		return retentionWriteHTTP(catchReply(t, 0), 200), nil
	}), 0)
	if _, err := client.CatchUpRetentionGeneration(context.Background(), &prepare); err != nil {
		t.Fatal(err)
	}
	for _, value := range []any{RetentionCatchUpSessionRequest{Session: catchToken}, request, RetentionCatchUpSessionResponse{Session: catchToken}} {
		if strings.Contains(fmt.Sprintf("%v %+v %#v", value, value, value), catchToken) {
			t.Fatal("session diagnostic leak")
		}
	}
}
func TestRetentionCatchUpInvalidAdmission(t *testing.T) {
	calls := 0
	client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { calls++; return nil, io.ErrUnexpectedEOF }), 0)
	ctx := context.Background()
	for action := 0; action < 7; action++ {
		for _, options := range []RequestOptions{{ApprovalBearerToken: "approval-token"}, {Timeout: -1}, {Timeout: 31 * time.Second}} {
			_, err := catchCall(client, ctx, action, options)
			requireRetentionKind(t, err, FailureInvalidRequest)
		}
		options := RequestOptions{IdempotencyKey: "not-accepted"}
		if action == 3 || action == 4 {
			options.IdempotencyKey = " private"
		}
		_, err := catchCall(client, ctx, action, options)
		requireRetentionKind(t, err, FailureInvalidRequest)
		_, err = catchCall(client, nil, action, RequestOptions{})
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	_, err := client.CatchUpRetentionGeneration(ctx, nil)
	requireRetentionKind(t, err, FailureInvalidRequest)
	for _, prepare := range []RetentionCatchUpRequest{{}, NewRetentionCatchUpRequest(0)} {
		_, err := client.CatchUpRetentionGeneration(ctx, &prepare)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	for _, token := range []string{"", strings.ToUpper(catchToken), "a", strings.Repeat("a", 33), strings.Repeat("g", 32)} {
		session := RetentionCatchUpSessionRequest{Session: token}
		_, err := client.RetentionCatchUpStatus(ctx, &session)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	for _, request := range []*RetentionCatchUpSessionSwitchRequest{nil, {}, {Session: catchToken}} {
		_, err := client.ActivateRetentionCatchUpSession(ctx, "key", request)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	request := NewRetentionCatchUpSessionSwitchRequest(catchToken, nil)
	_, err = client.RollbackRetentionCatchUpSession(ctx, "key", &request)
	requireRetentionKind(t, err, FailureInvalidRequest)
	for _, resource := range []string{"MaximumCandidates", "MaximumLogicalIOBytes", "MaximumDeviceIOBytes", "MaximumMetadataOperations"} {
		prepare := NewRetentionCatchUpRequest(1)
		reflect.ValueOf(&prepare.Limits).Elem().FieldByName(resource).SetUint(0)
		_, err := client.CatchUpRetentionGeneration(ctx, &prepare)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	for _, deadline := range []int{-1, 0, 604800001} {
		prepare := NewRetentionCatchUpRequest(1)
		prepare.Limits.DeadlineMs = deadline
		_, err := client.CatchUpRetentionGeneration(ctx, &prepare)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	for _, tail := range []int{-1, 0, 65} {
		prepare := NewRetentionCatchUpRequest(1)
		prepare.Limits.MaximumTailCommits = tail
		_, err := client.CatchUpRetentionGeneration(ctx, &prepare)
		requireRetentionKind(t, err, FailureInvalidRequest)
	}
	if calls != 0 {
		t.Fatal("invalid admitted", calls)
	}
}
func TestRetentionCatchUpPersistenceAtomic(t *testing.T) {
	original := NewRetentionCatchUpRequest(math.MaxUint64)
	original.Limits.MaximumCandidates = math.MaxUint64
	body := retentionBytes(t, original)
	var restored RetentionCatchUpRequest
	if err := json.Unmarshal(body, &restored); err != nil || restored != original {
		t.Fatal("restore", err)
	}
	for _, bad := range []string{"{}", "null", `{"extra":"` + strings.Repeat("x", 4097) + `"}`, strings.Replace(string(body), `"generation":`, `"extra":1,"generation":`, 1),
		strings.Replace(string(body), `"generation":`, `"generatio\u006e":1,"generation":`, 1),
		strings.Replace(string(body), `"generation":18446744073709551615`, `"generation":1e0`, 1),
		strings.Replace(string(body), `"maximum_candidates":18446744073709551615`, `"maximum_candidates":18446744073709551616`, 1),
		strings.Replace(string(body), `"maximum_tail_commits":64`, `"maximum_tail_commits":0`, 1)} {
		err := json.Unmarshal([]byte(bad), &restored)
		requireRetentionKind(t, err, FailureInvalidRequest)
		if restored != original {
			t.Fatal("invalid restore mutated receiver")
		}
	}
}

func TestRetentionCatchUpDefaultDelegationAndExactCap(t *testing.T) {
	for action := 0; action < 7; action++ {
		calls := 0
		client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
			calls++
			return retentionWriteHTTP(catchReply(t, action), 200), nil
		}), 0)
		prepare := NewRetentionCatchUpRequest(math.MaxUint64)
		session := RetentionCatchUpSessionRequest{Session: catchToken}
		var expected *uint64
		if action == 4 {
			value := uint64(1)
			expected = &value
		}
		request := NewRetentionCatchUpSessionSwitchRequest(catchToken, expected)
		var err error
		switch action {
		case 0:
			_, err = client.CatchUpRetentionGeneration(context.Background(), &prepare)
		case 1:
			_, err = client.RetentionCatchUpStatus(context.Background(), &session)
		case 2:
			_, err = client.AdvanceRetentionCatchUpSession(context.Background(), &session)
		case 3:
			_, err = client.ActivateRetentionCatchUpSession(context.Background(), "key", &request)
		case 4:
			_, err = client.RollbackRetentionCatchUpSession(context.Background(), "key", &request)
		case 5:
			_, err = client.RefreshRetentionCatchUpSession(context.Background(), &session)
		case 6:
			_, err = client.CancelRetentionCatchUpSession(context.Background(), &session)
		}
		if err != nil || calls != 1 {
			t.Fatal("default wrapper", action, err, calls)
		}
	}
	body := string(catchReply(t, 6))
	body += strings.Repeat(" ", 4096-len(body))
	client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { return retentionWriteHTTP([]byte(body), 200), nil }), 0)
	if _, err := catchCall(client, context.Background(), 6, RequestOptions{}); err != nil {
		t.Fatal("exact transport cap", err)
	}
}
func TestRetentionCatchUpClosedProof(t *testing.T) {
	original := retentionValue(t, catchReply(t, 0)).(map[string]any)
	proof := original["observation"].(map[string]any)
	for field := range proof {
		t.Run("missing-"+field, func(t *testing.T) {
			item := retentionValue(t, catchReply(t, 0)).(map[string]any)
			delete(item["observation"].(map[string]any), field)
			_, err := parseRetentionCatchUpSession(retentionBytes(t, item), catchToken, nil)
			requireRetentionKind(t, err, FailureProtocol)
		})
	}
	for field, replacement := range map[string]any{"generation": uint64(0), "state": "failed", "base_seq": uint64(0), "observed_head": uint64(0), "full_artifact": false,
		"checked_artifacts": uint64(0), "device_write_bytes": uint64(1), "examined_commits": uint64(1), "applied_commits": uint64(1), "applied_mutations": uint64(2), "extra": true} {
		t.Run("bad-"+field, func(t *testing.T) {
			item := retentionValue(t, catchReply(t, 0)).(map[string]any)
			item["observation"].(map[string]any)[field] = replacement
			_, err := parseRetentionCatchUpSession(retentionBytes(t, item), catchToken, nil)
			requireRetentionKind(t, err, FailureProtocol)
		})
	}
	compact := string(retentionBytes(t, original))
	for _, bad := range []string{`{"session":"` + catchToken + `",` + compact[1:], `{"sessio\u006e":"` + catchToken + `",` + compact[1:],
		strings.Replace(compact, `"base_seq":18446744073709551615`, `"base_seq":1.0`, 1),
		strings.Replace(compact, `"base_seq":18446744073709551615`, `"base_seq":18446744073709551616`, 1), strings.Repeat(" ", 4097)} {
		_, err := parseRetentionCatchUpSession([]byte(bad), catchToken, nil)
		requireRetentionKind(t, err, FailureProtocol)
	}
	_, err := parseRetentionCatchUpSession(catchReply(t, 0), strings.Repeat("b", 32), nil)
	requireRetentionKind(t, err, FailureProtocol)
	for _, field := range []string{"MaximumCandidates", "MaximumLogicalIOBytes", "MaximumDeviceIOBytes", "MaximumMetadataOperations"} {
		request := NewRetentionCatchUpRequest(math.MaxUint64)
		reflect.ValueOf(&request.Limits).Elem().FieldByName(field).SetUint(0)
		_, err := parseRetentionCatchUpSession(catchReply(t, 0), "", &request)
		requireRetentionKind(t, err, FailureProtocol)
	}
	proof["base_seq"] = uint64(0)
	proof["observed_head"] = uint64(500)
	proof["examined_commits"] = uint64(500)
	proof["examined_candidates"] = uint64(500)
	request := NewRetentionCatchUpRequest(math.MaxUint64)
	request.Limits.MaximumTailCommits = 1
	if _, err := parseRetentionCatchUpSession(retentionBytes(t, original), "", &request); err != nil {
		t.Fatal("tail is not cumulative", err)
	}
	proof["observed_head"] = uint64(math.MaxUint64)
	proof["examined_commits"] = uint64(math.MaxUint64)
	proof["examined_candidates"] = uint64(math.MaxUint64)
	proof["applied_mutations"] = uint64(1)
	_, err = parseRetentionCatchUpSession(retentionBytes(t, original), "", nil)
	requireRetentionKind(t, err, FailureProtocol)
}
func TestRetentionCatchUpCapsErrorsAndSingleAttempt(t *testing.T) {
	for action := 0; action < 7; action++ {
		t.Run(fmt.Sprint(action), func(t *testing.T) {
			options := RequestOptions{}
			if action == 3 || action == 4 {
				options.IdempotencyKey = "key"
			}
			for _, status := range []int{200, 409} {
				client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
					return retentionWriteHTTP([]byte(strings.Repeat("x", 4097)), status), nil
				}), 0)
				_, err := catchCall(client, context.Background(), action, options)
				requireRetentionKind(t, err, FailureResponseTooLarge)
			}
			client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
				return retentionWriteHTTP(catchReply(t, action), 200), nil
			}), 1)
			_, err := catchCall(client, context.Background(), action, options)
			requireRetentionKind(t, err, FailureResponseTooLarge)
			calls := 0
			client = retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) {
				calls++
				return retentionWriteHTTP([]byte(`{"code":"RETENTION_UNKNOWN","retryable":false,"message":"private-session","trace_id":"catch-trace"}`), 404), nil
			}), 0)
			_, err = catchCall(client, context.Background(), action, options)
			var api *APIError
			if !errors.As(err, &api) || api.Status != 404 || api.Code != "RETENTION_UNKNOWN" || api.TraceID != "catch-trace" || strings.Contains(api.Error(), "private-session") || calls != 1 {
				t.Fatal("original error", err)
			}
			for _, mode := range []string{"timeout", "cancel", "transport"} {
				ctx, cancel := context.WithCancel(context.Background())
				calls = 0
				client = retentionTestClient(t, roundTripFunc(func(r *http.Request) (*http.Response, error) {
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
				options.Timeout = time.Millisecond
				_, err := catchCall(client, ctx, action, options)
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
					t.Fatal("retried unknown operation")
				}
			}
		})
	}
}
func TestRetentionCatchUpRefreshCancelAndSwitchProof(t *testing.T) {
	for action, body := range map[int][]byte{5: retentionBytes(t, retentionValue(t, catchReply(t, 0)).(map[string]any)["observation"]), 6: []byte(`{"released":false}`),
		3: []byte(`{"generation":1,"state":"ready","commit_seq":2,"trace_id":"trace","idempotent_replay":false}`),
		4: []byte(`{"generation":1,"state":"active","commit_seq":2,"trace_id":"trace","idempotent_replay":false}`)} {
		client := retentionTestClient(t, roundTripFunc(func(*http.Request) (*http.Response, error) { return retentionWriteHTTP(body, 200), nil }), 0)
		options := RequestOptions{}
		if action == 3 || action == 4 {
			options.IdempotencyKey = "key"
		}
		_, err := catchCall(client, context.Background(), action, options)
		requireRetentionKind(t, err, FailureProtocol)
	}
}
