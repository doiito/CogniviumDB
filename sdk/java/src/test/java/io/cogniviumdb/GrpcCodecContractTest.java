package io.cogniviumdb;

import java.nio.charset.StandardCharsets;

public final class GrpcCodecContractTest {
    private GrpcCodecContractTest() {}

    public static void main(String[] arguments) throws Exception {
        byte[] query = "{\"cypher\":\"RETURN 1\"}".getBytes(StandardCharsets.UTF_8);
        byte[] request = GrpcCodec.encodeRequest(query, 1000, 1);
        require(hex(request).equals("0a157b22637970686572223a2252455455524e2031227d10e8071801"),
                "request golden");
        byte[] response = fromHex(
                "0a2f7b22726f7773223a5b5d2c22636f6e74696e756174696f6e223a6e756c6c2c22636f6d706c657465223a747275657d");
        require(new String(GrpcCodec.decodePage(response, 4096), StandardCharsets.UTF_8)
                .equals("{\"rows\":[],\"continuation\":null,\"complete\":true}"), "response golden");
        byte[] framed = GrpcCodec.frame(request);
        for (int split = 1; split <= framed.length; split++) {
            GrpcFrameDecoder decoder = new GrpcFrameDecoder(4096);
            for (int offset = 0; offset < framed.length; offset += split) {
                decoder.accept(framed, offset, Math.min(split, framed.length - offset));
            }
            require(hex(decoder.take()).equals(hex(request)), "frame split " + split);
            require(decoder.take() == null, "one frame only");
        }
        reject(new byte[] {1, 0, 0, 0, 0});
        reject(new byte[] {0, 0, 0, 0, 2, 1});
        System.out.println("JAVA GRPC CODEC PASS");
    }

    private static void reject(byte[] value) throws Exception {
        GrpcFrameDecoder decoder = new GrpcFrameDecoder(32);
        try {
            decoder.accept(value, 0, value.length);
            decoder.end();
            throw new AssertionError("invalid frame accepted");
        } catch (ClientException expected) {
            require(expected.getKind() == ClientException.Kind.PROTOCOL, "protocol classification");
        }
    }

    private static String hex(byte[] value) {
        StringBuilder output = new StringBuilder(value.length * 2);
        for (byte item : value) { output.append(String.format("%02x", item & 0xff)); }
        return output.toString();
    }

    private static byte[] fromHex(String value) {
        byte[] output = new byte[value.length() / 2];
        for (int index = 0; index < output.length; index++) {
            output[index] = (byte) Integer.parseInt(value.substring(index * 2, index * 2 + 2), 16);
        }
        return output;
    }

    private static void require(boolean value, String message) {
        if (!value) { throw new AssertionError(message); }
    }
}
