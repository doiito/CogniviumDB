package io.cogniviumdb;

import java.util.ArrayDeque;

final class GrpcFrameDecoder {
    private final int maximumMessageBytes;
    private final byte[] header = new byte[5];
    private final ArrayDeque<byte[]> complete = new ArrayDeque<byte[]>();
    private int headerBytes;
    private byte[] message;
    private int messageBytes;

    GrpcFrameDecoder(int maximumMessageBytes) throws ClientException {
        if (maximumMessageBytes < 1 || maximumMessageBytes > ClientConfig.MAX_MESSAGE_BYTES + 16) {
            throw protocol("gRPC frame byte boundary is invalid");
        }
        this.maximumMessageBytes = maximumMessageBytes;
    }

    void accept(byte[] input, int offset, int length) throws ClientException {
        if (input == null || offset < 0 || length < 0 || offset > input.length - length) {
            throw protocol("gRPC frame input slice is invalid");
        }
        int cursor = offset;
        int remaining = length;
        while (remaining > 0) {
            if (message == null) {
                int copied = Math.min(5 - headerBytes, remaining);
                System.arraycopy(input, cursor, header, headerBytes, copied);
                cursor += copied;
                remaining -= copied;
                headerBytes += copied;
                if (headerBytes < 5) { continue; }
                if (header[0] != 0) {
                    throw protocol("compressed gRPC responses are not accepted");
                }
                long declared = ((long) (header[1] & 0xff) << 24)
                        | ((long) (header[2] & 0xff) << 16)
                        | ((long) (header[3] & 0xff) << 8) | (long) (header[4] & 0xff);
                if (declared > maximumMessageBytes) {
                    throw new ClientException(ClientException.Kind.RESPONSE_TOO_LARGE,
                            "gRPC response exceeds its configured byte boundary");
                }
                message = new byte[(int) declared];
                messageBytes = 0;
                if (message.length == 0) { finishMessage(); }
            } else {
                int copied = Math.min(message.length - messageBytes, remaining);
                System.arraycopy(input, cursor, message, messageBytes, copied);
                cursor += copied;
                remaining -= copied;
                messageBytes += copied;
                if (messageBytes == message.length) { finishMessage(); }
            }
        }
    }

    byte[] take() { return complete.pollFirst(); }

    void end() throws ClientException {
        if (headerBytes != 0 || message != null) {
            throw protocol("gRPC response ended with a truncated frame");
        }
    }

    private void finishMessage() {
        complete.addLast(message);
        message = null;
        messageBytes = 0;
        headerBytes = 0;
    }

    private static ClientException protocol(String message) {
        return new ClientException(ClientException.Kind.PROTOCOL, message);
    }
}
