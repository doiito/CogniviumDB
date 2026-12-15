package io.cogniviumdb;

import java.io.ByteArrayOutputStream;

final class GrpcCodec {
    static final String METHOD = "/cognivium.query.v1.QueryService/StreamPages";
    static final String PROTO_SHA256 = "27c7d397d5eaa4610717837b21206866faebb99f53e6c7b995ae6af8363cca65";
    private static final int MAXIMUM_MESSAGE_BYTES = ClientConfig.MAX_MESSAGE_BYTES;

    private GrpcCodec() {}

    static byte[] encodeRequest(byte[] query, int pageRows, int execution) throws ClientException {
        if (query == null || query.length == 0 || query.length > MAXIMUM_MESSAGE_BYTES) {
            throw invalid("gRPC query JSON length is invalid");
        }
        if (pageRows < 1 || pageRows > 4096 || execution < 1 || execution > 3) {
            throw invalid("gRPC page rows or execution is invalid");
        }
        ByteArrayOutputStream output = new ByteArrayOutputStream(query.length + 16);
        output.write(0x0a);
        writeVarint(output, query.length);
        output.write(query, 0, query.length);
        output.write(0x10);
        writeVarint(output, pageRows);
        output.write(0x18);
        writeVarint(output, execution);
        return output.toByteArray();
    }

    static byte[] frame(byte[] message) throws ClientException {
        if (message == null || message.length > MAXIMUM_MESSAGE_BYTES) {
            throw invalid("gRPC message length is invalid");
        }
        byte[] output = new byte[message.length + 5];
        output[1] = (byte) (message.length >>> 24);
        output[2] = (byte) (message.length >>> 16);
        output[3] = (byte) (message.length >>> 8);
        output[4] = (byte) message.length;
        System.arraycopy(message, 0, output, 5, message.length);
        return output;
    }

    static byte[] decodePage(byte[] message, int maximumPageBytes) throws ClientException {
        if (message == null || message.length == 0 || maximumPageBytes < 1
                || maximumPageBytes > MAXIMUM_MESSAGE_BYTES) {
            throw protocol("gRPC QueryPage protobuf is invalid");
        }
        Cursor cursor = new Cursor();
        int tag = readVarint(message, cursor);
        if (tag != 0x0a) {
            throw protocol("gRPC QueryPage protobuf has an unknown field");
        }
        int length = readVarint(message, cursor);
        if (length < 1 || length > maximumPageBytes || length != message.length - cursor.offset) {
            throw protocol("gRPC QueryPage protobuf length is invalid");
        }
        byte[] output = new byte[length];
        System.arraycopy(message, cursor.offset, output, 0, length);
        return output;
    }

    private static void writeVarint(ByteArrayOutputStream output, int value) {
        while (value >= 0x80) {
            output.write((value & 0x7f) | 0x80);
            value >>>= 7;
        }
        output.write(value);
    }

    private static int readVarint(byte[] input, Cursor cursor) throws ClientException {
        long value = 0L;
        for (int index = 0; index < 5; index++) {
            if (cursor.offset >= input.length) {
                throw protocol("gRPC protobuf varint is truncated");
            }
            int current = input[cursor.offset++] & 0xff;
            value |= (long) (current & 0x7f) << (index * 7);
            if ((current & 0x80) == 0) {
                if (index > 0 && current == 0) {
                    throw protocol("gRPC protobuf varint is not canonical");
                }
                if (value > Integer.MAX_VALUE) {
                    throw protocol("gRPC protobuf varint exceeds Java array bounds");
                }
                return (int) value;
            }
        }
        throw protocol("gRPC protobuf varint overflows uint32");
    }

    private static ClientException invalid(String message) {
        return new ClientException(ClientException.Kind.INVALID_REQUEST, message);
    }

    private static ClientException protocol(String message) {
        return new ClientException(ClientException.Kind.PROTOCOL, message);
    }

    private static final class Cursor { int offset; }
}
