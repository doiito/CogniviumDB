// Actual client process invoked by the Rust daemon fixture, never a mock server.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	db "github.com/doiito/CogniviumDB/sdk/go/cogniviumdb"
)

func require(ok bool, message string) {
	if !ok {
		panic(message)
	}
}
func apiError(err error, status int, code string) {
	var api *db.APIError
	require(errors.As(err, &api) && api.Status == status && api.Code == code && !api.Retryable, fmt.Sprintf("API error %v", err))
}
func client(base, key string) *db.Client {
	c, err := db.NewClient(db.Config{BaseURL: base, BearerToken: key, AllowInsecureLoopback: true, RequestTimeout: 5 * time.Second})
	if err != nil {
		panic(err)
	}
	return c
}
func main() {
	require(len(os.Args) == 4, "phase/base/cursor required")
	phase, base, path := os.Args[1], os.Args[2], os.Args[3]
	c := client(base, "read-key")
	defer c.CloseIdleConnections()
	ctx := context.Background()
	switch phase {
	case "before":
		request := db.DefaultRetentionGenerationsRequest()
		request.Limit = 1
		page, err := c.RetentionGenerations(ctx, &request)
		if err != nil {
			panic(err)
		}
		require(page.Revision == 3 && len(page.Rows) == 1 && page.Rows[0].Generation == 1 && page.Continuation != nil, "first page")
		request = db.DefaultRetentionGenerationsRequest()
		request.Continuation = *page.Continuation
		next, err := c.RetentionGenerations(ctx, &request)
		if err != nil {
			panic(err)
		}
		require(len(next.Rows) == 2 && next.Rows[0].Generation == 2 && next.Rows[1].Generation == 3 && next.Continuation == nil, "next page")
		metadata, err := c.RetentionGeneration(ctx, 3, nil)
		if err != nil {
			panic(err)
		}
		require(metadata.Generation == 3, "get")
		health, err := c.RetentionHealth(ctx, nil)
		if err != nil {
			panic(err)
		}
		require(health.TotalGenerations == 3 && health.Building == 3, "health")
		request = db.DefaultRetentionGenerationsRequest()
		request.State = db.RetentionRetired
		request.MaximumExamined = 1
		empty, err := c.RetentionGenerations(ctx, &request)
		if err != nil {
			panic(err)
		}
		require(len(empty.Rows) == 0 && empty.Examined == 1 && empty.Continuation != nil, "empty filter")
		denied := client(base, "tenant-owner")
		defer denied.CloseIdleConnections()
		_, err = denied.RetentionHealth(ctx, nil)
		apiError(err, 403, "FORBIDDEN")
		file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			panic(err)
		}
		_, err = file.WriteString(*page.Continuation)
		if err != nil {
			panic(err)
		}
		if err = file.Close(); err != nil {
			panic(err)
		}
	case "after":
		info, err := os.Stat(path)
		if err != nil {
			panic(err)
		}
		require(info.Size() > 0 && info.Size() <= 512, "saved cursor bound")
		token, err := os.ReadFile(path)
		if err != nil {
			panic(err)
		}
		request := db.DefaultRetentionGenerationsRequest()
		request.Continuation = string(token)
		_, err = c.RetentionGenerations(ctx, &request)
		apiError(err, 409, "RETENTION_CATALOG_CURSOR")
		health, err := c.RetentionHealth(ctx, nil)
		if err != nil {
			panic(err)
		}
		require(health.CatalogRevision == 3, "restart revision")
	default:
		panic("unknown phase")
	}
	fmt.Printf("ACTUAL GO RETENTION %s PASS\n", phase)
}
