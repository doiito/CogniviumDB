// Actual compiled SDK with caller-persisted explicit CAS requests and receipts.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"time"

	db "github.com/doiito/CogniviumDB/sdk/go/cogniviumdb"
)

func require(ok bool, message string) {
	if !ok {
		panic(message)
	}
}
func check(err error) {
	if err != nil {
		panic(err)
	}
}
func client(base, token string) *db.Client {
	c, err := db.NewClient(db.Config{BaseURL: base, BearerToken: token, AllowInsecureLoopback: true, RequestTimeout: 5 * time.Second})
	check(err)
	return c
}
func apiFailure(err error, status int, code string) {
	var api *db.APIError
	require(errors.As(err, &api) && api.Status == status && api.Code == code && !api.Retryable, "unexpected API error")
	progress, err := api.RetentionBuildProgress()
	check(err)
	require(progress == nil, "switch fake build progress")
}

type saved struct {
	Requests []db.RetentionSwitchRequest
	Receipts []db.RetentionWriteResponse
}

func main() {
	require(len(os.Args) == 4, "phase/base/receipts required")
	phase, base, path := os.Args[1], os.Args[2], os.Args[3]
	ctx := context.Background()
	c := client(base, "native-manager")
	defer c.CloseIdleConnections()
	var original saved
	if phase == "before" {
		for _, token := range []string{"read-key", "tenant-manager"} {
			denied := client(base, token)
			expected := uint64(999)
			request := db.NewRetentionSwitchRequest(&expected)
			_, err := denied.ActivateRetentionGeneration(ctx, 1, "go-denied", &request)
			apiFailure(err, 403, "FORBIDDEN")
			_, err = denied.RollbackRetentionGeneration(ctx, 1, "go-denied", &request)
			apiFailure(err, 403, "FORBIDDEN")
			denied.CloseIdleConnections()
		}
		prepare := func(generation uint64) {
			register := db.DefaultRetentionRegisterRequest("retention.paged", `{"version":1}`)
			registered, err := c.RegisterRetentionGeneration(ctx, fmt.Sprintf("go-register-%d", generation), &register)
			check(err)
			require(registered.Generation == generation, "registered identity")
			_, err = c.BuildRetentionGeneration(ctx, generation, fmt.Sprintf("go-build-%d", generation), nil)
			check(err)
		}
		first := db.NewRetentionSwitchRequest(nil)
		one, two := uint64(1), uint64(2)
		next, back := db.NewRetentionSwitchRequest(&one), db.NewRetentionSwitchRequest(&two)
		prepare(1)
		wrong := uint64(999)
		bad := db.NewRetentionSwitchRequest(&wrong)
		_, err := c.ActivateRetentionGeneration(ctx, 1, "go-first", &bad)
		apiFailure(err, 409, "RETENTION_SWITCH_CAS")
		active, err := c.ActivateRetentionGeneration(ctx, 1, "go-first", &first)
		check(err)
		prepare(2)
		nextActive, err := c.ActivateRetentionGeneration(ctx, 2, "go-next", &next)
		check(err)
		observer := client(base, "read-key")
		retired, err := observer.RetentionGeneration(ctx, 1, nil)
		observer.CloseIdleConnections()
		check(err)
		require(retired.State == db.RetentionRetired, "old generation not retired")
		replay, err := c.ActivateRetentionGeneration(ctx, 1, "go-first", &first)
		check(err)
		expected := *active
		expected.IdempotentReplay = true
		require(reflect.DeepEqual(expected, *replay), "original Retired receipt changed")
		rolled, err := c.RollbackRetentionGeneration(ctx, 1, "go-back", &back)
		check(err)
		require(active.CommitSeq == 4 && nextActive.CommitSeq == 7 && rolled.CommitSeq == 8, "original commit sequence")
		original = saved{[]db.RetentionSwitchRequest{first, next, back}, []db.RetentionWriteResponse{*active, *nextActive, *rolled}}
		encoded, err := json.Marshal(original)
		check(err)
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		check(err)
		_, writeErr := file.Write(encoded)
		closeErr := file.Close()
		check(writeErr)
		check(closeErr)
	} else {
		require(phase == "after", "unknown phase")
		info, err := os.Stat(path)
		check(err)
		require(info.Size() > 0 && info.Size() <= 4096, "saved receipt bound")
		encoded, err := os.ReadFile(path)
		check(err)
		check(json.Unmarshal(encoded, &original))
	}
	require(len(original.Requests) == 3 && len(original.Receipts) == 3, "three original requests and receipts")
	first, err := c.ActivateRetentionGeneration(ctx, 1, "go-first", &original.Requests[0])
	check(err)
	next, err := c.ActivateRetentionGeneration(ctx, 2, "go-next", &original.Requests[1])
	check(err)
	back, err := c.RollbackRetentionGeneration(ctx, 1, "go-back", &original.Requests[2])
	check(err)
	for index, receipt := range []*db.RetentionWriteResponse{first, next, back} {
		expected := original.Receipts[index]
		expected.IdempotentReplay = true
		require(reflect.DeepEqual(expected, *receipt), "original receipt changed after restart")
	}
	drift := original.Requests[0]
	drift.Limits.DeadlineMs = 29999
	_, err = c.ActivateRetentionGeneration(ctx, 1, "go-first", &drift)
	apiFailure(err, 409, "CONFLICT")
	fmt.Printf("RETENTION SWITCH GO %s PASS\n", phase)
}
