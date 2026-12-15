package io.cogniviumdb;

import java.io.BufferedInputStream;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.Random;
import static io.cogniviumdb.TransportTestSupport.*;

public final class Http1CodecContractTest {
    private Http1CodecContractTest() {}
    public static void main(String[] arguments) throws Exception {
        check("framing-fixed-length", () -> equal("{}", text(parse(response("Content-Length: 2\r\n", "{}"), 64))));
        check("framing-chunked-extension-trailer", () -> equal("{}", text(parse(response("Transfer-Encoding: chunked\r\n",
                "1;foo=bar;quoted=\"a\\\"b\"\r\n{\r\n1\r\n}\r\n0\r\nX-Checksum: opaque\r\n\r\n"), 64))));
        check("framing-close-delimited", () -> {
            Http1Codec.Result result = parse(response("", "{}"), 64); equal("{}", text(result)); equal(false, result.reusable);
        });
        check("framing-informational-then-final", () -> equal("{}", text(parse("HTTP/1.1 100 Continue\r\n\r\n"
                + response("Content-Length: 2\r\n", "{}"), 64))));
        check("framing-204-and-304-metadata-length", () -> {
            Http1Codec.Result noContent = parse("HTTP/1.1 204 No Content\r\n\r\n",64);
            equal(204, noContent.response.status()); equal(true, noContent.reusable);
            Http1Codec.Result notModified = parse("HTTP/1.1 304 Not Modified\r\nContent-Length: 10000\r\n\r\n",64);
            equal(0, notModified.response.body().length); equal(false, notModified.reusable);
        });
        check("framing-only-success-status-is-reusable", () -> {
            equal(true, parse(response("Content-Length: 2\r\n", "{}"),64).reusable);
            for (int status : new int[] {300,401,403,409,503}) {
                equal(false, parse("HTTP/1.1 " + status + " Error\r\nContent-Length: 2\r\n\r\n{}",64).reusable);
            }
        });
        check("framing-extra-buffer-is-not-reused", () -> equal(false, parse(response("Content-Length: 2\r\n", "{}poison"),64).reusable));
        check("framing-http10-is-not-reused", () -> equal(false, parse(response("Content-Length: 2\r\n", "{}").replace("HTTP/1.1","HTTP/1.0"),64).reusable));
        check("framing-close-token-is-not-reused", () -> equal(false, parse(response("Content-Length: 2\r\nConnection: keep-alive, CLOSE\r\n", "{}"),64).reusable));
        String[][] invalid = {
            {"dual-cl", "Content-Length: 2\r\nContent-Length: 2\r\n", "{}"},
            {"conflicting-cl", "Content-Length: 2\r\nContent-Length: 3\r\n", "{}"},
            {"cl-and-te", "Content-Length: 2\r\nTransfer-Encoding: chunked\r\n", "0\r\n\r\n"},
            {"cl-sign", "Content-Length: +2\r\n", "{}"},
            {"cl-negative", "Content-Length: -1\r\n", ""},
            {"cl-overflow", "Content-Length: 9223372036854775808\r\n", ""},
            {"cl-list", "Content-Length: 2, 2\r\n", "{}"},
            {"cl-unicode", "Content-Length: ٢\r\n", "{}"},
            {"unknown-transfer", "Transfer-Encoding: gzip, chunked\r\n", ""},
            {"unknown-encoding", "Content-Encoding: gzip\r\nContent-Length: 2\r\n", "{}"},
            {"obs-fold", " folded: bad\r\n", ""},
            {"name-space", "Content-Length : 2\r\n", "{}"},
            {"header-control", "X-Test: a\u0001b\r\n", ""},
            {"header-bare-lf", "X-Test: a\nb\r\n", ""},
            {"huge-line", "X-Test: " + repeat("x",8193) + "\r\n", ""},
            {"huge-aggregate", repeat("X-Test: " + repeat("x",8000) + "\r\n",5), ""},
            {"too-many-fields", repeat("X-Test: x\r\n",129), ""},
            {"duplicate-version", "X-Cognivium-Protocol-Version: 1\r\n", ""},
            {"duplicate-type", "Content-Type: application/json\r\n", ""},
            {"chunk-sign", "Transfer-Encoding: chunked\r\n", "+2\r\n{}\r\n0\r\n\r\n"},
            {"chunk-overflow", "Transfer-Encoding: chunked\r\n", "fffffffffffffffff\r\n"},
            {"chunk-termination", "Transfer-Encoding: chunked\r\n", "2\r\n{}XX0\r\n\r\n"},
            {"chunk-extension-empty", "Transfer-Encoding: chunked\r\n", "2;\r\n{}\r\n0\r\n\r\n"},
            {"chunk-extension-quote", "Transfer-Encoding: chunked\r\n", "2;foo=\"bad\r\n{}\r\n0\r\n\r\n"},
            {"trailer-cl", "Transfer-Encoding: chunked\r\n", "0\r\nContent-Length: 0\r\n\r\n"},
            {"trailer-version", "Transfer-Encoding: chunked\r\n", "0\r\nX-Cognivium-Protocol-Version: 2\r\n\r\n"}
        };
        for (String[] example : invalid) {
            check("framing-reject-" + example[0], () -> rejects(ClientException.Kind.PROTOCOL,
                    () -> parse(response(example[1], example[2]),64)));
        }
        for (String status : new String[] {"HTTP/2.0 200 OK", "HTTP/1.1 099 bad", "HTTP/1.1 600 bad", "HTTP/1.1 20 bad", "HTTP/1.1 200Xbad", "HTTP/1.1 101 Upgrade"}) {
            check("framing-reject-status-" + status.replace(' ','-'), () -> rejects(ClientException.Kind.PROTOCOL, () -> parse(status + "\r\n\r\n",64)));
        }
        check("framing-reject-too-many-interim", () -> rejects(ClientException.Kind.PROTOCOL,
                () -> parse(repeat("HTTP/1.1 100 Continue\r\n\r\n",5) + response("Content-Length: 2\r\n", "{}"),64)));
        check("framing-reject-204-length", () -> rejects(ClientException.Kind.PROTOCOL, () -> parse("HTTP/1.1 204 None\r\nContent-Length: 0\r\n\r\n",64)));
        check("framing-reject-interim-length", () -> rejects(ClientException.Kind.PROTOCOL, () -> parse("HTTP/1.1 100 Continue\r\nContent-Length: 0\r\n\r\n",64)));
        check("framing-reject-http10-transfer", () -> rejects(ClientException.Kind.PROTOCOL,
                () -> parse(response("Transfer-Encoding: chunked\r\n", "0\r\n\r\n").replace("HTTP/1.1","HTTP/1.0"),64)));
        for (String framing : new String[] {"Content-Length: 65\r\n", "Transfer-Encoding: chunked\r\n", ""}) {
            check("framing-cap-" + framing.trim(), () -> rejects(ClientException.Kind.RESPONSE_TOO_LARGE,
                    () -> parse(response(framing, framing.startsWith("Transfer") ? "41\r\n" : repeat("x",65)),64)));
        }
        for (String incomplete : new String[] {"HTTP/1.1 200", response("Content-Length: 3\r\n", "{}"), response("Transfer-Encoding: chunked\r\n", "2\r\n{}\r\n")}) {
            check("framing-incomplete-" + incomplete.length(), () -> {
                try { parse(incomplete,64); throw new AssertionError("incomplete success"); }
                catch (EOFException expected) { /* Never a success or partial body. */ }
            });
        }
        check("framing-chunk-control-budget", () -> rejects(ClientException.Kind.PROTOCOL,
                () -> parse(response("Transfer-Encoding: chunked\r\n",repeat("1;" + repeat("x",8000) + "\r\na\r\n",132) + "0\r\n\r\n"),1024)));
        check("framing-128-single-byte-chunks-and-terminal", () -> equal(128,
                parse(response("Transfer-Encoding: chunked\r\n",repeat("1\r\na\r\n",128) + "0\r\n\r\n"),128).response.body().length));
        check("framing-bounded-seeded-mutational-smoke", Http1CodecContractTest::mutations);
    }
    private static String text(Http1Codec.Result result) { return new String(result.response.body(),StandardCharsets.UTF_8); }
    private static Http1Codec.Result parse(String input, int maximum) throws Exception { return parse(bytes(input),maximum); }
    private static Http1Codec.Result parse(byte[] input, int maximum) throws Exception {
        try (Socket socket = new Socket(); TransportDeadline guard = new TransportDeadline(System.nanoTime() + 1000000000L)) {
            guard.attach(socket);
            return new Http1Codec(new BufferedInputStream(new ByteArrayInputStream(input),8192),guard).read(maximum);
        }
    }
    private static void mutations() throws Exception {
        Random random = new Random(0x444L);
        byte[] valid = bytes(response("Transfer-Encoding: chunked\r\n", "2\r\n{}\r\n0\r\n\r\n"));
        for (int iteration = 0; iteration < 10000; iteration++) {
            byte[] input = valid.clone();
            for (int edit = 0; edit < 1 + iteration % 8; edit++) { input[random.nextInt(input.length)] = (byte)random.nextInt(256); }
            try { parse(input,64); } catch (ClientException | IOException expected) { /* No unchecked failure or unbounded allocation. */ }
        }
    }
}
