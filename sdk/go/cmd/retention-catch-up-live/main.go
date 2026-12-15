// Actual Go/Java handoff of a finite remote session and complete original commands.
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
func failure(err error, status int) {
	var api *db.APIError
	require(errors.As(err, &api) && api.Status == status && !api.Retryable, "unexpected catch-up failure")
}

type receipt struct {
	Generation uint64 `json:"generation"`
	CommitSeq  uint64 `json:"commit_seq"`
	TraceID    string `json:"trace_id"`
}
type record struct {
	Operation string                     `json:"operation"`
	Key       string                     `json:"key"`
	Prepare   db.RetentionCatchUpRequest `json:"prepare"`
	Expected  *uint64                    `json:"expected"`
	Receipt   receipt                    `json:"receipt"`
}
type saved struct {
	Session  string                     `json:"session"`
	Head     uint64                     `json:"head"`
	Prepare  db.RetentionCatchUpRequest `json:"prepare"`
	Receipts []record                   `json:"receipts"`
}

func load(path string) saved {
	info, err := os.Stat(path)
	check(err)
	require(info.Size() > 0 && info.Size() <= 32768, "saved bound")
	body, err := os.ReadFile(path)
	check(err)
	var value saved
	check(json.Unmarshal(body, &value))
	return value
}
func save(path string, value saved, create bool) {
	body, err := json.Marshal(value)
	check(err)
	flags := os.O_WRONLY | os.O_TRUNC
	if create {
		flags = os.O_WRONLY | os.O_CREATE | os.O_EXCL
	}
	file, err := os.OpenFile(path, flags, 0600)
	check(err)
	_, err = file.Write(body)
	check(err)
	check(file.Sync())
	check(file.Close())
}
func main() {
	require(len(os.Args) == 4, "phase/base/path required")
	phase, base, path := os.Args[1], os.Args[2], os.Args[3]
	ctx := context.Background()
	c := client(base, "native-catch")
	defer c.CloseIdleConnections()
	var value saved
	switch phase {
	case "prepare":
		prepare := db.NewRetentionCatchUpRequest(1)
		for _, token := range []string{"read-key", "tenant-manager"} {
			denied := client(base, token)
			_, err := denied.CatchUpRetentionGeneration(ctx, &prepare)
			failure(err, 403)
			denied.CloseIdleConnections()
		}
		first, err := c.CatchUpRetentionGeneration(ctx, &prepare)
		check(err)
		request := db.RetentionCatchUpSessionRequest{Session: first.Session}
		foreign := client(base, "foreign-catch")
		_, err = foreign.RetentionCatchUpStatus(ctx, &request)
		failure(err, 404)
		foreign.CloseIdleConnections()
		status, err := c.RetentionCatchUpStatus(ctx, &request)
		check(err)
		require(reflect.DeepEqual(first, status), "same-head observation changed")
		value = saved{Session: first.Session, Head: first.Observation.ObservedHead, Prepare: prepare, Receipts: []record{}}
	case "activate":
		value = load(path)
		request := db.RetentionCatchUpSessionRequest{Session: value.Session}
		status, err := c.RetentionCatchUpStatus(ctx, &request)
		check(err)
		require(status.Observation.Generation == 2, "cross-client target")
		advanced, err := c.AdvanceRetentionCatchUpSession(ctx, &request)
		check(err)
		require(advanced.Observation.ObservedHead == value.Head, "same-head advance")
		expected := uint64(1)
		switchRequest := db.NewRetentionCatchUpSessionSwitchRequest(value.Session, &expected)
		result, err := c.ActivateRetentionCatchUpSession(ctx, "native-catch-activate-2", &switchRequest)
		check(err)
		require(result.Generation == 2 && result.CommitSeq == value.Head+1 && !result.IdempotentReplay, "prepared activation receipt")
		value.Receipts = append(value.Receipts, record{Operation: "activate", Key: "native-catch-activate-2", Prepare: value.Prepare, Expected: &expected,
			Receipt: receipt{result.Generation, result.CommitSeq, result.TraceID}})
		_, err = c.RetentionCatchUpStatus(ctx, &request)
		failure(err, 404)
		value.Head = result.CommitSeq
		value.Prepare = db.NewRetentionCatchUpRequest(1)
		retired, err := c.CatchUpRetentionGeneration(ctx, &value.Prepare)
		check(err)
		require(retired.Observation.State == db.RetentionRetired, "retired prepare")
		value.Session = retired.Session
	case "after":
		value = load(path)
		old := db.RetentionCatchUpSessionRequest{Session: value.Session}
		_, err := c.RetentionCatchUpStatus(ctx, &old)
		failure(err, 404)
		require(len(value.Receipts) == 3, "three durable originals")
		for _, entry := range value.Receipts {
			request := db.NewRetentionSwitchRequest(entry.Expected)
			request.Limits = entry.Prepare.Limits
			var result *db.RetentionWriteResponse
			if entry.Operation == "activate" {
				result, err = c.ActivateRetentionGeneration(ctx, entry.Prepare.Generation, entry.Key, &request)
			} else {
				require(entry.Operation == "rollback", "operation")
				result, err = c.RollbackRetentionGeneration(ctx, entry.Prepare.Generation, entry.Key, &request)
			}
			check(err)
			require(result.IdempotentReplay && result.State == db.RetentionActive && result.Generation == entry.Receipt.Generation &&
				result.CommitSeq == entry.Receipt.CommitSeq && result.TraceID == entry.Receipt.TraceID, "original confirmation changed")
		}
		prepare := db.NewRetentionCatchUpRequest(2)
		fresh, err := c.CatchUpRetentionGeneration(ctx, &prepare)
		check(err)
		request := db.RetentionCatchUpSessionRequest{Session: fresh.Session}
		released, err := c.CancelRetentionCatchUpSession(ctx, &request)
		check(err)
		require(released.Released, "new cancel")
	default:
		panic("unknown phase")
	}
	if phase != "after" {
		save(path, value, phase == "prepare")
	}
	fmt.Printf("RETENTION CATCH-UP GO %s PASS\n", phase)
}
