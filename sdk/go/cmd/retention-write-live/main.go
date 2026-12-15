// Actual management client, invoked by the source-bound daemon process harness.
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
func main() {
	require(len(os.Args) == 4, "phase/base/receipts required")
	phase, base, path := os.Args[1], os.Args[2], os.Args[3]
	ctx := context.Background()
	register := db.DefaultRetentionRegisterRequest("retention.paged", `{"version":1}`)
	fail := db.DefaultRetentionFailRequest("BUILD_FAILED")
	c := client(base, "native-manager")
	defer c.CloseIdleConnections()
	var original []db.RetentionWriteResponse
	if phase == "before" {
		for _, token := range []string{"read-key", "tenant-manager"} {
			denied := client(base, token)
			_, err := denied.RegisterRetentionGeneration(ctx, "go-denied", &register)
			denied.CloseIdleConnections()
			var api *db.APIError
			require(errors.As(err, &api) && api.Status == 403 && api.Code == "FORBIDDEN" && !api.Retryable, "authorization bypass")
		}
		building, err := c.RegisterRetentionGeneration(ctx, "go-register", &register)
		check(err)
		require(building.Generation == 1 && building.CommitSeq == 2, "registered identity")
		bounded := db.DefaultRetentionBuildRequest()
		bounded.MaximumMetadataOperations = 1
		_, err = c.BuildRetentionGeneration(ctx, 1, "go-bounded", &bounded)
		var api *db.APIError
		require(errors.As(err, &api) && api.Code == "IO_OPERATION_LIMIT", "physical budget bypass")
		progress, err := api.RetentionBuildProgress()
		check(err)
		require(progress != nil && progress.IO != nil && progress.IO.MetadataOperations == 1, "physical progress")
		ready, err := c.BuildRetentionGeneration(ctx, 1, "go-build", nil)
		check(err)
		failed, err := c.FailRetentionGeneration(ctx, 1, "go-fail", &fail)
		check(err)
		require(ready.CommitSeq == 3 && failed.CommitSeq == 4, "original commits")
		original = []db.RetentionWriteResponse{*building, *ready, *failed}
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
		require(info.Size() > 0 && info.Size() <= 2048, "saved receipts bound")
		encoded, err := os.ReadFile(path)
		check(err)
		check(json.Unmarshal(encoded, &original))
	}
	require(len(original) == 3, "three original receipts required")
	building, err := c.RegisterRetentionGeneration(ctx, "go-register", &register)
	check(err)
	ready, err := c.BuildRetentionGeneration(ctx, 1, "go-build", nil)
	check(err)
	failed, err := c.FailRetentionGeneration(ctx, 1, "go-fail", &fail)
	check(err)
	for index, receipt := range []*db.RetentionWriteResponse{building, ready, failed} {
		expected := original[index]
		expected.IdempotentReplay = true
		require(reflect.DeepEqual(expected, *receipt), "original operation receipt changed after state transition/restart")
	}
	fmt.Printf("RETENTION MANAGEMENT GO %s PASS\n", phase)
}
