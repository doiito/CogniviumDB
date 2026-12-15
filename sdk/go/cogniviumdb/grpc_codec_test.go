package cogniviumdb

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"testing"
)

type grpcSchemaLock struct {
	SchemaVersion int    `json:"schema_version"`
	Proto         string `json:"proto"`
	SHA256        string `json:"sha256"`
	Method        string `json:"method"`
	Golden        struct {
		QueryJSONUTF8 string `json:"query_json_utf8"`
		PageRows      int    `json:"page_rows"`
		Execution     int    `json:"execution"`
		RequestHex    string `json:"request_hex"`
		PageJSONUTF8  string `json:"page_json_utf8"`
		ResponseHex   string `json:"response_hex"`
	} `json:"golden"`
}

func loadGRPCSchemaLock(t *testing.T) grpcSchemaLock {
	t.Helper()
	body, err := os.ReadFile("../grpc-schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var lock grpcSchemaLock
	if err := json.Unmarshal(body, &lock); err != nil {
		t.Fatal(err)
	}
	return lock
}

func TestGRPCCodecMatchesCanonicalGolden(t *testing.T) {
	lock := loadGRPCSchemaLock(t)
	if lock.SchemaVersion != 1 || lock.Proto != "proto/cognivium/query/v1/query.proto" ||
		lock.SHA256 != grpcProtoSHA256 || lock.Method != grpcMethodPath {
		t.Fatalf("unexpected schema lock: %+v", lock)
	}
	request, err := encodeGRPCStreamPagesRequest([]byte(lock.Golden.QueryJSONUTF8), lock.Golden.PageRows, lock.Golden.Execution)
	if err != nil || hex.EncodeToString(request) != lock.Golden.RequestHex {
		t.Fatalf("request golden mismatch: %x %v", request, err)
	}
	response, err := hex.DecodeString(lock.Golden.ResponseHex)
	if err != nil {
		t.Fatal(err)
	}
	page, err := decodeGRPCQueryPageMessage(response, 4096)
	if err != nil || string(page) != lock.Golden.PageJSONUTF8 {
		t.Fatalf("response golden mismatch: %q %v", page, err)
	}
}

type boundedChunkReader struct {
	reader io.Reader
	limit  int
}

func (reader *boundedChunkReader) Read(target []byte) (int, error) {
	if len(target) > reader.limit {
		target = target[:reader.limit]
	}
	return reader.reader.Read(target)
}

func TestGRPCFrameReaderHandlesEveryChunkBoundaryAndCoalescing(t *testing.T) {
	first, err := encodeGRPCFrame([]byte{0x0a, 0x01, 'a'})
	if err != nil {
		t.Fatal(err)
	}
	second, err := encodeGRPCFrame([]byte{0x0a, 0x01, 'b'})
	if err != nil {
		t.Fatal(err)
	}
	combined := append(first, second...)
	for limit := 1; limit <= len(combined); limit++ {
		reader := &boundedChunkReader{reader: bytes.NewReader(combined), limit: limit}
		one, oneErr := readGRPCFrame(reader, 32)
		two, twoErr := readGRPCFrame(reader, 32)
		_, endErr := readGRPCFrame(reader, 32)
		if oneErr != nil || twoErr != nil || !errors.Is(endErr, io.EOF) ||
			hex.EncodeToString(one) != "0a0161" || hex.EncodeToString(two) != "0a0162" {
			t.Fatalf("chunk %d: %x/%v %x/%v end=%v", limit, one, oneErr, two, twoErr, endErr)
		}
	}
}

func TestGRPCFrameAndProtobufRejectCompressionTruncationAndDrift(t *testing.T) {
	frame, err := encodeGRPCFrame([]byte{0x0a, 0x00})
	if err != nil {
		t.Fatal(err)
	}
	frame[0] = 1
	for _, testCase := range []struct {
		name string
		call func() error
	}{
		{"compressed", func() error { _, failure := readGRPCFrame(bytes.NewReader(frame), 32); return failure }},
		{"truncated-frame", func() error {
			_, failure := readGRPCFrame(bytes.NewReader([]byte{0, 0, 0, 0, 2, 1}), 32)
			return failure
		}},
		{"oversized-frame", func() error { _, failure := readGRPCFrame(bytes.NewReader([]byte{0, 0, 0, 0, 2}), 1); return failure }},
		{"noncanonical-varint", func() error {
			_, failure := decodeGRPCQueryPageMessage([]byte{0x0a, 0x81, 0x00, 'a'}, 32)
			return failure
		}},
		{"unknown-field", func() error { _, failure := decodeGRPCQueryPageMessage([]byte{0x12, 0x01, 'a'}, 32); return failure }},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			if err := testCase.call(); err == nil {
				t.Fatal("invalid gRPC input was accepted")
			}
		})
	}
}

func TestGRPCPageJSONIsDuplicateSafeBoundedAndExact(t *testing.T) {
	page, err := decodeGRPCQueryPageJSON([]byte(`{"rows":[{"id":"resource-a","score":1.5,"large":9007199254740993}],"continuation":null,"complete":true}`), 4096)
	if err != nil || !page.Complete || page.Continuation != nil || len(page.Rows) != 1 {
		t.Fatalf("page decode: %+v %v", page, err)
	}
	row, ok := page.Rows[0].(map[string]any)
	if !ok || row["large"] != json.Number("9007199254740993") {
		t.Fatalf("exact number lost: %#v", page.Rows)
	}
	for _, invalid := range [][]byte{
		[]byte(`{"rows":[],"rows":[],"continuation":null,"complete":true}`),
		[]byte(`{"rows":[],"continuation":null,"complete":true} trailing`),
		{0xff},
	} {
		if _, err := decodeGRPCQueryPageJSON(invalid, 4096); err == nil {
			t.Fatalf("invalid JSON accepted: %q", invalid)
		}
	}
	if _, err := decodeGRPCQueryPageJSON(bytes.Repeat([]byte{' '}, 4097), 4096); err == nil {
		t.Fatal("oversized JSON accepted")
	}
}
