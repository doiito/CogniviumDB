// Actual Go client process invoked by the Rust production daemon fixture.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"

	db "github.com/doiito/CogniviumDB/sdk/go/cogniviumdb"
)

const maximumScenarioBytes = 16 * 1024

type scenario struct {
	BaseURL               string   `json:"base_url"`
	BearerToken           string   `json:"bearer_token"`
	ClientCertificateFile string   `json:"client_certificate_file"`
	ClientPrivateKeyFile  string   `json:"client_private_key_file"`
	ExpectedStatuses      []string `json:"expected_statuses"`
	Mode                  string   `json:"mode"`
	ServerCAFile          string   `json:"server_ca_file"`
}

var query = map[string]any{
	"cypher":      "MATCH (r:Resource) RETURN r.id ORDER BY r.id LIMIT 4",
	"deadline_ms": 30000,
}

func main() {
	if len(os.Args) != 2 {
		fail("ArgumentError")
	}
	value, err := readScenario(os.Args[1])
	if err != nil {
		fail("ScenarioError")
	}
	config := db.Config{
		BaseURL:               value.BaseURL,
		BearerToken:           value.BearerToken,
		RequestTimeout:        10 * time.Second,
		ServerCAFile:          value.ServerCAFile,
		ClientCertificateFile: value.ClientCertificateFile,
		ClientPrivateKeyFile:  value.ClientPrivateKeyFile,
		ServerName:            "localhost",
	}
	switch value.Mode {
	case "positive":
		err = positive(config)
	case "cancel":
		err = cancel(config)
	case "reject":
		err = reject(config, value.ExpectedStatuses)
	default:
		err = errors.New("unsupported mode")
	}
	if err != nil {
		name := "UnknownError"
		var server *db.GRPCServerError
		var client *db.ClientError
		switch {
		case errors.As(err, &server):
			name = "GRPCServerError:" + string(server.Status)
		case errors.As(err, &client):
			name = "ClientError:" + string(client.Kind)
		default:
			name = fmt.Sprintf("%T", err)
		}
		fail(name)
	}
	fmt.Printf("GO GRPC LIVE PASS: %s\n", value.Mode)
}

func positive(config db.Config) error {
	client, err := db.NewGRPCQueryClient(config, db.GRPCQueryClientOptions{})
	if err != nil {
		return err
	}
	defer client.Close()
	stream, err := client.StreamPages(context.Background(), query, streamOptions())
	if err != nil {
		return err
	}
	ids, err := readIDs(stream)
	if err != nil {
		return err
	}
	return requireIDs(ids)
}

func cancel(config db.Config) error {
	client, err := db.NewGRPCQueryClient(config, db.GRPCQueryClientOptions{MaxConcurrentStreams: 1})
	if err != nil {
		return err
	}
	defer client.Close()
	stream, err := client.StreamPages(context.Background(), query, streamOptions())
	if err != nil {
		return err
	}
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	ids, err := pageIDs(first)
	if err != nil || len(ids) != 1 || ids[0] != "resource-a" {
		return errors.New("cancellation did not receive the first page")
	}
	if extra, extraErr := client.StreamPages(context.Background(), query, streamOptions()); extraErr == nil {
		_ = extra.Close()
		return errors.New("active stream did not retain its concurrency slot")
	} else if !clientFailure(extraErr, db.FailureInvalidRequest) {
		return extraErr
	}
	if err := stream.Close(); err != nil {
		return err
	}
	replacement, err := openAfterRelease(client, context.Background())
	if err != nil {
		return err
	}
	ids, err = readIDs(replacement)
	if err != nil {
		return err
	}
	if err := requireIDs(ids); err != nil {
		return err
	}

	cancelContext, cancelCall := context.WithCancel(context.Background())
	unused, err := client.StreamPages(cancelContext, query, streamOptions())
	if err != nil {
		cancelCall()
		return err
	}
	cancelCall()
	_ = unused
	last, err := openAfterRelease(client, context.Background())
	if err != nil {
		return err
	}
	ids, err = readIDs(last)
	if err != nil {
		return err
	}
	return requireIDs(ids)
}

func reject(config db.Config, expected []string) error {
	accepted := make(map[string]struct{}, len(expected))
	for _, status := range expected {
		accepted[status] = struct{}{}
	}
	if len(accepted) == 0 {
		return errors.New("expected statuses are empty")
	}
	client, err := db.NewGRPCQueryClient(config, db.GRPCQueryClientOptions{})
	if err != nil {
		if _, allowed := accepted["TRANSPORT_UNAVAILABLE"]; allowed {
			var failure *db.ClientError
			if errors.As(err, &failure) && failure.Kind == db.FailureTransport {
				return nil
			}
		}
		return err
	}
	defer client.Close()
	stream, err := client.StreamPages(context.Background(), query, streamOptions())
	if err != nil {
		if _, allowed := accepted["TRANSPORT_UNAVAILABLE"]; allowed && clientFailure(err, db.FailureTransport) {
			return nil
		}
		return err
	}
	pages := 0
	for {
		_, err = stream.Recv()
		if err == nil {
			pages++
			continue
		}
		if errors.Is(err, io.EOF) {
			return errors.New("rejected stream completed without an error")
		}
		var server *db.GRPCServerError
		if pages == 0 && errors.As(err, &server) {
			if _, allowed := accepted[string(server.Status)]; allowed {
				return nil
			}
		}
		if pages == 0 && clientFailure(err, db.FailureTransport) {
			if _, allowed := accepted["TRANSPORT_UNAVAILABLE"]; allowed {
				return nil
			}
		}
		return err
	}
}

func streamOptions() db.GRPCStreamOptions {
	return db.GRPCStreamOptions{
		Purpose:   "research",
		Workspace: "space-a",
		PageRows:  1,
		Execution: db.QueryExecutionAuto,
	}
}

func openAfterRelease(client *db.GRPCQueryClient, ctx context.Context) (*db.GRPCPageStream, error) {
	deadline := time.Now().Add(time.Second)
	for {
		stream, err := client.StreamPages(ctx, query, streamOptions())
		if err == nil {
			return stream, nil
		}
		if !clientFailure(err, db.FailureInvalidRequest) || time.Now().After(deadline) {
			return nil, err
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func readIDs(stream *db.GRPCPageStream) ([]string, error) {
	defer stream.Close()
	var output []string
	for {
		page, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return output, nil
		}
		if err != nil {
			return nil, err
		}
		ids, err := pageIDs(page)
		if err != nil {
			return nil, err
		}
		output = append(output, ids...)
	}
}

func pageIDs(page *db.QueryPage) ([]string, error) {
	output := make([]string, 0, len(page.Rows))
	for _, value := range page.Rows {
		row, ok := value.(map[string]any)
		if !ok {
			return nil, errors.New("query row is not an object")
		}
		id, ok := row["id"].(string)
		if !ok {
			return nil, errors.New("query row ID is invalid")
		}
		output = append(output, id)
	}
	return output, nil
}

func requireIDs(ids []string) error {
	sort.Strings(ids)
	want := []string{"resource-a", "resource-b", "resource-c"}
	if len(ids) != len(want) {
		return errors.New("consumer returned an unexpected row count")
	}
	for index := range want {
		if ids[index] != want[index] {
			return errors.New("consumer returned unexpected rows")
		}
	}
	return nil
}

func clientFailure(err error, kind db.FailureKind) bool {
	var failure *db.ClientError
	return errors.As(err, &failure) && failure.Kind == kind
}

func readScenario(path string) (scenario, error) {
	if !filepath.IsAbs(path) || len(path) == 0 {
		return scenario{}, errors.New("scenario path is invalid")
	}
	before, err := os.Lstat(path)
	if err != nil || !before.Mode().IsRegular() || before.Mode()&os.ModeSymlink != 0 ||
		before.Mode().Perm() != 0o600 || before.Size() <= 0 || before.Size() > maximumScenarioBytes {
		return scenario{}, errors.New("scenario metadata is invalid")
	}
	descriptor, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return scenario{}, errors.New("scenario could not be opened safely")
	}
	file := os.NewFile(uintptr(descriptor), path)
	if file == nil {
		_ = syscall.Close(descriptor)
		return scenario{}, errors.New("scenario descriptor is invalid")
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !sameIdentity(before, opened) {
		return scenario{}, errors.New("scenario identity changed")
	}
	body, err := io.ReadAll(io.LimitReader(file, maximumScenarioBytes+1))
	if err != nil || len(body) == 0 || len(body) > maximumScenarioBytes {
		return scenario{}, errors.New("scenario body is invalid")
	}
	after, descriptorErr := file.Stat()
	named, namedErr := os.Lstat(path)
	if descriptorErr != nil || namedErr != nil || !sameIdentity(before, after) || !sameIdentity(before, named) {
		return scenario{}, errors.New("scenario identity changed")
	}
	decoder := json.NewDecoder(bytesReader(body))
	decoder.DisallowUnknownFields()
	var value scenario
	if err := decoder.Decode(&value); err != nil {
		return scenario{}, errors.New("scenario JSON is invalid")
	}
	if err := requireJSONEOF(decoder); err != nil {
		return scenario{}, err
	}
	if value.BaseURL == "" || value.BearerToken == "" || value.ClientCertificateFile == "" ||
		value.ClientPrivateKeyFile == "" || value.ServerCAFile == "" || value.Mode == "" {
		return scenario{}, errors.New("scenario is incomplete")
	}
	return value, nil
}

func sameIdentity(left, right os.FileInfo) bool {
	return left != nil && right != nil && os.SameFile(left, right) && left.Size() == right.Size() && left.ModTime() == right.ModTime()
}

type byteReader struct {
	body   []byte
	offset int
}

func bytesReader(body []byte) *byteReader { return &byteReader{body: body} }

func (reader *byteReader) Read(target []byte) (int, error) {
	if reader.offset == len(reader.body) {
		return 0, io.EOF
	}
	count := copy(target, reader.body[reader.offset:])
	reader.offset += count
	return count, nil
}

func requireJSONEOF(decoder *json.Decoder) error {
	var extra any
	if err := decoder.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("scenario JSON has trailing data")
	}
	return nil
}

func fail(name string) {
	fmt.Fprintf(os.Stderr, "GO GRPC LIVE FAIL: %s\n", name)
	os.Exit(1)
}
