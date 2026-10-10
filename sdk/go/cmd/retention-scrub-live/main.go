// Actual fresh immutable-base checks through the ordinary HTTP transport.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	db "github.com/doiito/CogniviumDB/sdk/go/cogniviumdb"
	"os"
	"reflect"
	"strings"
	"time"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}
func require(ok bool, reason string) {
	if !ok {
		panic(reason)
	}
}
func client(base, token string) *db.Client {
	c, err := db.NewClient(db.Config{BaseURL: base, BearerToken: token, AllowInsecureLoopback: true, RequestTimeout: 5 * time.Second})
	check(err)
	return c
}
func denied(c *db.Client, status int, request *db.RetentionScrubRequest) {
	_, err := c.ScrubRetentionGeneration(context.Background(), 1, request)
	var api *db.APIError
	require(errors.As(err, &api) && api.Status == status && !strings.Contains(api.Error(), "schedule.data"), "original failure status")
	progress, err := api.RetentionBuildProgress()
	check(err)
	require(progress == nil, "scrub fake progress")
}
func main() {
	require(len(os.Args) == 4, "phase/base/proof required")
	phase, base, path := os.Args[1], os.Args[2], os.Args[3]
	require(phase == "before" || phase == "damaged" || phase == "restored" || phase == "after", "unknown phase")
	c := client(base, "native-scrub")
	defer c.CloseIdleConnections()
	if phase == "damaged" {
		denied(c, 500, nil)
		fmt.Println("RETENTION SCRUB GO damaged PASS")
		return
	}
	if phase == "before" {
		for _, token := range []string{"read-key", "tenant-manager"} {
			observer := client(base, token)
			denied(observer, 403, nil)
			observer.CloseIdleConnections()
		}
		budget := db.DefaultRetentionScrubRequest()
		budget.Limits.MaximumMetadataOperations = 1
		denied(c, 503, &budget)
	}
	first, err := c.ScrubRetentionGeneration(context.Background(), 1, nil)
	check(err)
	second, err := c.ScrubRetentionGeneration(context.Background(), 1, nil)
	check(err)
	require(reflect.DeepEqual(first, second), "fresh proof changed")
	require(first.Generation == 1 && first.State == db.RetentionReady && first.Scope == "base_artifact" && first.FullArtifact && first.CheckedArtifacts > 0 && first.DeviceReadBytes > 0 && first.DeviceWriteBytes == 0, "incomplete base proof")
	if phase == "before" {
		body, err := json.Marshal(first)
		check(err)
		file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		check(err)
		_, writeErr := file.Write(body)
		closeErr := file.Close()
		check(writeErr)
		check(closeErr)
	} else {
		info, err := os.Stat(path)
		check(err)
		require(info.Size() > 0 && info.Size() <= 2048, "saved proof bound")
		body, err := os.ReadFile(path)
		check(err)
		var original db.RetentionScrubResponse
		check(json.Unmarshal(body, &original))
		require(reflect.DeepEqual(original, *first), "proof changed after restoration/restart")
	}
	fmt.Printf("RETENTION SCRUB GO %s PASS\n", phase)
}
