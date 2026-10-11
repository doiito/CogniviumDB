// Actual HTTP and cross-language replay of complete persisted terminal requests.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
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
	value, err := db.NewClient(db.Config{BaseURL: base, BearerToken: token, AllowInsecureLoopback: true, RequestTimeout: 5 * time.Second})
	check(err)
	return value
}
func failure(err error, status int, code string) {
	var api *db.APIError
	require(errors.As(err, &api) && api.Status == status && (code == "" || api.Code == code) && !api.Retryable, "unexpected terminal API error")
}

type record struct {
	Operation string                       `json:"operation"`
	Request   string                       `json:"request"`
	Key       string                       `json:"key"`
	Receipt   db.RetentionTerminalResponse `json:"receipt"`
}
type saved struct {
	Records      []record `json:"records"`
	Continuation *string  `json:"continuation"`
}

func load(path string) saved {
	info, err := os.Stat(path)
	check(err)
	require(info.Size() > 0 && info.Size() <= 32768, "saved bound")
	body, err := os.ReadFile(path)
	check(err)
	var result saved
	check(json.Unmarshal(body, &result))
	return result
}
func replay(c *db.Client, value record) {
	var response *db.RetentionTerminalHTTPResponse
	var err error
	if value.Operation == "reclaim" {
		var request db.RetentionReclaimRequest
		check(json.Unmarshal([]byte(value.Request), &request))
		response, err = c.ReclaimRetentionGenerations(context.Background(), value.Key, &request)
	} else {
		require(value.Operation == "discard", "operation")
		var request db.RetentionDiscardFailedRequest
		check(json.Unmarshal([]byte(value.Request), &request))
		response, err = c.DiscardFailedRetentionGenerations(context.Background(), value.Key, &request)
	}
	check(err)
	expected := value.Receipt
	expected.IdempotentReplay = true
	require(response.PhysicalProgress == nil && reflect.DeepEqual(response.Receipt, expected), "original cross-language receipt changed")
}
func main() {
	require(len(os.Args) == 4, "phase/base/path required")
	phase, base, path := os.Args[1], os.Args[2], os.Args[3]
	ctx := context.Background()
	c := client(base, "native-terminal")
	defer c.CloseIdleConnections()
	var original saved
	if phase == "before" {
		for _, token := range []string{"read-key", "tenant-manager"} {
			denied := client(base, token)
			plan := db.DefaultRetentionReclamationPlanRequest(db.RetentionReclaimRetired)
			_, err := denied.PlanRetentionReclamation(ctx, &plan)
			failure(err, 403, "FORBIDDEN")
			reclaim := db.NewRetentionReclaimRequest([]uint64{1}, 1)
			_, err = denied.ReclaimRetentionGenerations(ctx, "go-denied", &reclaim)
			failure(err, 403, "FORBIDDEN")
			failed := db.NewRetentionDiscardFailedRequest([]uint64{4, 6}, 1)
			_, err = denied.DiscardFailedRetentionGenerations(ctx, "go-denied", &failed)
			failure(err, 403, "FORBIDDEN")
			denied.CloseIdleConnections()
		}
		for _, kind := range []db.RetentionTerminalKind{db.RetentionReclaimRetired, db.RetentionDiscardFailed} {
			plan := db.DefaultRetentionReclamationPlanRequest(kind)
			plan.Limit = 1
			page, err := c.PlanRetentionReclamation(ctx, &plan)
			check(err)
			require(page.Continuation != nil, "bounded continuation")
			next := db.DefaultRetentionReclamationPlanRequest(kind)
			next.Continuation = page.Continuation
			tail, err := c.PlanRetentionReclamation(ctx, &next)
			check(err)
			require(tail.Revision == page.Revision && tail.ObservedHead == page.ObservedHead, "frozen page")
			name := "reclaim"
			var body []byte
			var result *db.RetentionTerminalHTTPResponse
			key := "go-terminal-reclaim"
			if kind == db.RetentionReclaimRetired {
				request := db.NewRetentionReclaimRequest([]uint64{1}, page.Revision)
				body, err = json.Marshal(request)
				check(err)
				var restored db.RetentionReclaimRequest
				check(json.Unmarshal(body, &restored))
				result, err = c.ReclaimRetentionGenerations(ctx, key, &restored)
			} else {
				name = "discard"
				key = "go-terminal-discard"
				request := db.NewRetentionDiscardFailedRequest([]uint64{4, 6}, page.Revision)
				body, err = json.Marshal(request)
				check(err)
				var restored db.RetentionDiscardFailedRequest
				check(json.Unmarshal(body, &restored))
				result, err = c.DiscardFailedRetentionGenerations(ctx, key, &restored)
			}
			check(err)
			require(!result.Receipt.IdempotentReplay && result.PhysicalProgress != nil, "fresh terminal outcome")
			value := record{name, string(body), key, result.Receipt}
			replay(c, value)
			original.Records = append(original.Records, value)
			if kind == db.RetentionReclaimRetired {
				var drift db.RetentionReclaimRequest
				check(json.Unmarshal(body, &drift))
				drift.Limits.DeadlineMs = 29999
				_, err = c.ReclaimRetentionGenerations(ctx, key, &drift)
			} else {
				var drift db.RetentionDiscardFailedRequest
				check(json.Unmarshal(body, &drift))
				drift.Limits.DeadlineMs = 29999
				_, err = c.DiscardFailedRetentionGenerations(ctx, key, &drift)
			}
			failure(err, 409, "CONFLICT")
		}
	} else {
		require(phase == "cross" || phase == "after", "phase")
		original = load(path)
	}
	values := original.Records
	if phase == "cross" {
		values = load(filepath.Join(filepath.Dir(path), "java-terminal-cursor.json")).Records
	}
	require(len(values) == 2, "two original commands")
	for _, value := range values {
		replay(c, value)
	}
	if phase == "cross" {
		request := db.DefaultRetentionReclamationPlanRequest(db.RetentionReclaimRetired)
		request.Limit = 1
		page, err := c.PlanRetentionReclamation(ctx, &request)
		check(err)
		require(page.Continuation != nil, "restart cursor")
		original.Continuation = page.Continuation
	}
	if phase == "after" {
		request := db.DefaultRetentionReclamationPlanRequest(db.RetentionReclaimRetired)
		request.Continuation = original.Continuation
		require(request.Continuation != nil, "persisted cursor")
		_, err := c.PlanRetentionReclamation(ctx, &request)
		failure(err, 409, "")
	}
	if phase != "after" {
		body, err := json.Marshal(original)
		check(err)
		flags := os.O_WRONLY | os.O_TRUNC
		if phase == "before" {
			flags = os.O_WRONLY | os.O_CREATE | os.O_EXCL
		}
		file, err := os.OpenFile(path, flags, 0600)
		check(err)
		_, err = file.Write(body)
		check(err)
		check(file.Sync())
		check(file.Close())
	}
	fmt.Printf("RETENTION TERMINAL GO %s PASS\n", phase)
}
