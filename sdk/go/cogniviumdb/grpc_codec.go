package cogniviumdb

import (
	"encoding/binary"
	"io"
	"math"
)

const (
	grpcMethodPath    = "/cognivium.query.v1.QueryService/StreamPages"
	grpcProtoSHA256   = "27c7d397d5eaa4610717837b21206866faebb99f53e6c7b995ae6af8363cca65"
	grpcQueryJSONTag  = byte(0x0a)
	grpcPageRowsTag   = byte(0x10)
	grpcExecutionTag  = byte(0x18)
	grpcPageJSONTag   = byte(0x0a)
	grpcEnvelopeBytes = 5
)

func encodeGRPCStreamPagesRequest(queryJSON []byte, pageRows, execution int) ([]byte, error) {
	if len(queryJSON) == 0 || uint64(len(queryJSON)) > math.MaxUint32 {
		return nil, invalidRequest("gRPC query JSON length is invalid")
	}
	if pageRows < 1 || pageRows > 4096 {
		return nil, invalidRequest("page rows must be within 1..=4096")
	}
	if execution < 1 || execution > 3 {
		return nil, invalidRequest("gRPC execution is invalid")
	}
	output := make([]byte, 0, len(queryJSON)+16)
	output = append(output, grpcQueryJSONTag)
	output = appendGRPCVarint(output, uint64(len(queryJSON)))
	output = append(output, queryJSON...)
	output = append(output, grpcPageRowsTag)
	output = appendGRPCVarint(output, uint64(pageRows))
	output = append(output, grpcExecutionTag, byte(execution))
	return output, nil
}

func encodeGRPCFrame(message []byte) ([]byte, error) {
	if uint64(len(message)) > math.MaxUint32 {
		return nil, invalidRequest("gRPC message length is invalid")
	}
	frame := make([]byte, grpcEnvelopeBytes+len(message))
	binary.BigEndian.PutUint32(frame[1:grpcEnvelopeBytes], uint32(len(message)))
	copy(frame[grpcEnvelopeBytes:], message)
	return frame, nil
}

func readGRPCFrame(reader io.Reader, maximumMessageBytes int64) ([]byte, error) {
	if maximumMessageBytes < 1 || maximumMessageBytes > maxMessageBytes+1024 {
		return nil, grpcProtocol("gRPC message byte boundary is invalid")
	}
	var header [grpcEnvelopeBytes]byte
	read, err := io.ReadFull(reader, header[:])
	if err == io.EOF && read == 0 {
		return nil, io.EOF
	}
	if err != nil {
		return nil, grpcProtocol("gRPC response ended with a truncated frame header")
	}
	if header[0] != 0 {
		return nil, grpcProtocol("compressed gRPC responses are not accepted")
	}
	length := int64(binary.BigEndian.Uint32(header[1:]))
	if length > maximumMessageBytes {
		return nil, grpcResponseTooLarge(maximumMessageBytes)
	}
	message := make([]byte, int(length))
	if _, err := io.ReadFull(reader, message); err != nil {
		return nil, grpcProtocol("gRPC response ended with a truncated frame body")
	}
	return message, nil
}

func decodeGRPCQueryPageMessage(message []byte, maximumPageBytes int64) ([]byte, error) {
	if len(message) == 0 {
		return nil, grpcProtocol("gRPC QueryPage protobuf is empty")
	}
	if maximumPageBytes < 1 || maximumPageBytes > maxMessageBytes {
		return nil, grpcProtocol("gRPC QueryPage byte boundary is invalid")
	}
	tag, offset, err := readGRPCVarint(message, 0)
	if err != nil {
		return nil, err
	}
	if tag != uint32(grpcPageJSONTag) {
		return nil, grpcProtocol("gRPC QueryPage protobuf has an unknown field")
	}
	length, offset, err := readGRPCVarint(message, offset)
	if err != nil {
		return nil, err
	}
	if int64(length) > maximumPageBytes {
		return nil, grpcResponseTooLarge(maximumPageBytes)
	}
	if length == 0 || int64(length) != int64(len(message)-offset) {
		return nil, grpcProtocol("gRPC QueryPage protobuf length is invalid")
	}
	page := make([]byte, int(length))
	copy(page, message[offset:])
	return page, nil
}

func appendGRPCVarint(target []byte, value uint64) []byte {
	for value >= 0x80 {
		target = append(target, byte(value)|0x80)
		value >>= 7
	}
	return append(target, byte(value))
}

func readGRPCVarint(input []byte, offset int) (uint32, int, error) {
	var value uint64
	for index := 0; index < 5; index++ {
		if offset >= len(input) {
			return 0, 0, grpcProtocol("gRPC protobuf varint is truncated")
		}
		current := input[offset]
		offset++
		value |= uint64(current&0x7f) << (7 * index)
		if current&0x80 == 0 {
			if index > 0 && current == 0 {
				return 0, 0, grpcProtocol("gRPC protobuf varint is not canonical")
			}
			if value > math.MaxUint32 {
				return 0, 0, grpcProtocol("gRPC protobuf varint overflows uint32")
			}
			return uint32(value), offset, nil
		}
	}
	return 0, 0, grpcProtocol("gRPC protobuf varint overflows uint32")
}
