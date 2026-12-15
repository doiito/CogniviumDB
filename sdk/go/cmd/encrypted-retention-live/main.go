package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	db "github.com/doiito/CogniviumDB/sdk/go/cogniviumdb"
	"os"
	"reflect"
	"time"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}
func require(ok bool) {
	if !ok {
		panic("encrypted Retention client contract")
	}
}
func client(base, token string) *db.Client {
	c, e := db.NewClient(db.Config{BaseURL: base, BearerToken: token, AllowInsecureLoopback: true, RequestTimeout: 5 * time.Second})
	check(e)
	return c
}
func main() {
	require(len(os.Args) == 4)
	phase, base, path := os.Args[1], os.Args[2], os.Args[3]
	require(phase == "before" || phase == "after")
	ctx := context.Background()
	register := db.DefaultRetentionRegisterRequest("retention.paged", `{"version":1}`)
	if phase == "before" {
		for _, token := range []string{"read-only-key", "tenant-admin"} {
			c := client(base, token)
			_, err := c.RegisterRetentionGeneration(ctx, "encrypted-go-denied", &register)
			c.CloseIdleConnections()
			var api *db.APIError
			require(errors.As(err, &api) && api.Status == 403)
		}
	}
	c := client(base, "retention-admin")
	defer c.CloseIdleConnections()
	registered, err := c.RegisterRetentionGeneration(ctx, "encrypted-go-register", &register)
	check(err)
	build := db.DefaultRetentionBuildRequest()
	build.DeadlineMs = 30000
	if phase == "before" {
		short := build
		short.MaximumMetadataOperations = 1
		_, err := c.BuildRetentionGeneration(ctx, registered.Generation, "encrypted-go-build", &short)
		var api *db.APIError
		require(errors.As(err, &api) && api.Code == "IO_OPERATION_LIMIT")
		progress, e := api.RetentionBuildProgress()
		check(e)
		require(progress != nil && progress.IO != nil && progress.IO.MetadataOperations == 1)
	}
	ready, err := c.BuildRetentionGeneration(ctx, registered.Generation, "encrypted-go-build", &build)
	check(err)
	receipts := []db.RetentionWriteResponse{*registered, *ready}
	if phase == "before" {
		data, e := json.Marshal(receipts)
		check(e)
		check(os.WriteFile(path, data, 0600))
	} else {
		data, e := os.ReadFile(path)
		check(e)
		var original []db.RetentionWriteResponse
		check(json.Unmarshal(data, &original))
		require(len(original) == 2)
		for i := range original {
			original[i].IdempotentReplay = true
		}
		require(reflect.DeepEqual(receipts, original))
	}
	fmt.Printf("ENCRYPTED RETENTION Go %s PASS\n", phase)
}
