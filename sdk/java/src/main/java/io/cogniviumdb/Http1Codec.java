package io.cogniviumdb;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/** Database HTTP/1.1 subset. Bounded framing is independent of business JSON parsing. */
final class Http1Codec {
    static final int MAX_REQUEST_HEADERS = 64 * 1024;
    static final int MAX_RESPONSE_HEADERS = 32 * 1024;
    static final int MAX_FIELDS = 128;
    private static final int MAX_LINE = 8192;
    private final BufferedInputStream input;
    private final TransportDeadline deadline;
    private int headerBytes;
    private int fields;

    Http1Codec(BufferedInputStream input, TransportDeadline deadline) {
        this.input = input;
        this.deadline = deadline;
    }

    static byte[] requestHead(TransportRequest request) throws ClientException {
        String host = request.origin().getHost();
        boolean tls = "https".equalsIgnoreCase(request.origin().getScheme());
        int port = request.origin().getPort() < 0 ? (tls ? 443 : 80) : request.origin().getPort();
        if (host == null || port < 1 || port > 65535) { throw invalid(); }
        if (host.startsWith("[")) { host = host.substring(1, host.length() - 1); }
        String path = request.pathAndQuery();
        if (!token(request.method()) || path == null || !path.startsWith("/") || path.startsWith("//")
                || request.method().length() + path.length() + 11 > MAX_LINE) {
            throw invalid();
        }
        for (int index = 0; index < path.length(); index++) {
            char value = path.charAt(index);
            if (value <= 32 || value >= 127 || value == '#') { throw invalid(); }
        }
        String authority = host.indexOf(':') < 0 ? host : "[" + host + "]";
        if (port != (tls ? 443 : 80)) { authority += ":" + port; }
        StringBuilder encoded = new StringBuilder(request.method()).append(' ').append(path)
                .append(" HTTP/1.1\r\nHost: ").append(authority).append("\r\nAccept-Encoding: identity\r\n");
        for (Map.Entry<String, String> header : request.headers().entrySet()) {
            if (!token(header.getKey()) || !headerValue(header.getValue())) { throw invalid(); }
            encoded.append(header.getKey()).append(": ").append(header.getValue()).append("\r\n");
        }
        byte[] body = request.bodyBytes();
        if (body != null) { encoded.append("Content-Length: ").append(body.length).append("\r\n"); }
        encoded.append("\r\n");
        if (encoded.length() > MAX_REQUEST_HEADERS) { throw invalid(); }
        final ByteBuffer bytes;
        try {
            bytes = StandardCharsets.UTF_8.newEncoder().onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT).encode(CharBuffer.wrap(encoded));
        } catch (CharacterCodingException malformed) { throw invalid(); }
        if (bytes.remaining() > MAX_REQUEST_HEADERS) { throw invalid(); }
        byte[] head = new byte[bytes.remaining()];
        bytes.get(head);
        return head;
    }

    static void write(OutputStream output, TransportRequest request) throws IOException {
        output.write(request.headBytes());
        byte[] body = request.bodyBytes();
        if (body != null) { output.write(body); }
        output.flush();
    }

    Result read(int maximum) throws IOException, ClientException {
        Map<String, String> headers;
        int status;
        boolean http11;
        int informational = 0;
        while (true) {
            String line = line(true);
            if (line.length() < 12 || !(line.startsWith("HTTP/1.1 ") || line.startsWith("HTTP/1.0 "))
                    || (line.length() > 12 && line.charAt(12) != ' ')) { throw protocol(); }
            http11 = line.startsWith("HTTP/1.1 ");
            status = (int) number(line.substring(9, 12), 10, 599);
            if (status < 100 || status == 101) { throw protocol(); }
            headers = headers(false);
            if (status >= 200) { break; }
            if (++informational > 4 || headers.containsKey("content-length") || headers.containsKey("transfer-encoding")) {
                throw protocol();
            }
        }
        String transfer = headers.get("transfer-encoding");
        String length = headers.get("content-length");
        String encoding = headers.get("content-encoding");
        if (transfer != null && (length != null || !http11 || !"chunked".equalsIgnoreCase(transfer))) {
            throw protocol();
        }
        if (encoding != null && !"identity".equalsIgnoreCase(encoding)) { throw protocol(); }
        // A non-success response may have been produced before the server consumed the
        // request body.  Never pool that connection and never replay the request.
        boolean reusable = status >= 200 && status < 300 && http11
                && !containsToken(headers.get("connection"), "close");
        byte[] body;
        if (status == 204 || status == 304) {
            if (transfer != null || (status == 204 && length != null)) { throw protocol(); }
            if (length != null) { number(length, 10, Long.MAX_VALUE); }
            body = new byte[0];
        } else if (transfer != null) {
            body = chunked(maximum);
        } else if (length != null) {
            long declared = number(length, 10, Long.MAX_VALUE);
            if (declared > maximum) { throw tooLarge(); }
            body = exact((int) declared);
        } else {
            reusable = false;
            body = untilClose(maximum);
        }
        // Buffered bytes outside this response must never become the next response.
        if (input.available() != 0) { reusable = false; }
        return new Result(new TransportResponse(status, headers, body), reusable);
    }

    private Map<String, String> headers(boolean trailer) throws IOException, ClientException {
        Map<String, String> result = new LinkedHashMap<String, String>();
        while (true) {
            String line = line(true);
            if (line.isEmpty()) { return result; }
            if (++fields > MAX_FIELDS) { throw protocol(); }
            int colon = line.indexOf(':');
            if (colon <= 0 || !token(line.substring(0, colon))) { throw protocol(); }
            String name = line.substring(0, colon).toLowerCase(Locale.ROOT);
            String value = trimOws(line.substring(colon + 1));
            if (!headerValue(value)) { throw protocol(); }
            if (trailer && forbiddenTrailer(name)) { throw protocol(); }
            String old = result.get(name);
            if (old != null) {
                if (singleValue(name)) { throw protocol(); }
                value = old + ", " + value;
            }
            result.put(name, value);
        }
    }

    private byte[] chunked(int maximum) throws IOException, ClientException {
        try (ByteArrayOutputStream body = new ByteArrayOutputStream(Math.min(8192, maximum))) {
            int chunks = 0;
            int framingBytes = 0;
            while (true) {
                // Bound framing overhead even for adversarial one-byte chunks.
                if (++chunks > maximum + 1) { throw protocol(); }
                String line = line(false);
                framingBytes += line.length() + 4;
                if (framingBytes > 1024 * 1024) { throw protocol(); }
                int extension = line.indexOf(';');
                String size = extension < 0 ? line : line.substring(0, extension);
                if (extension >= 0) { extensions(line.substring(extension)); }
                long count = number(size, 16, Long.MAX_VALUE);
                if (count > maximum - body.size()) { throw tooLarge(); }
                if (count == 0L) { headers(true); return body.toByteArray(); }
                copyExact(body, (int) count);
                if (readByte() != '\r' || readByte() != '\n') { throw protocol(); }
            }
        }
    }

    private byte[] exact(int count) throws IOException, ClientException {
        try (ByteArrayOutputStream body = new ByteArrayOutputStream(Math.min(8192, count))) {
            copyExact(body, count);
            return body.toByteArray();
        }
    }

    private void copyExact(ByteArrayOutputStream body, int count) throws IOException {
        byte[] buffer = new byte[Math.min(8192, Math.max(1, count))];
        while (count > 0) {
            deadline.beforeRead();
            int read = input.read(buffer, 0, Math.min(buffer.length, count));
            if (read < 0) { throw new EOFException("incomplete HTTP body"); }
            body.write(buffer, 0, read);
            count -= read;
        }
    }

    private byte[] untilClose(int maximum) throws IOException, ClientException {
        try (ByteArrayOutputStream body = new ByteArrayOutputStream(Math.min(8192, maximum))) {
            byte[] buffer = new byte[8192];
            while (true) {
                deadline.beforeRead();
                int read = input.read(buffer, 0, Math.min(buffer.length, maximum - body.size() + 1));
                if (read < 0) { return body.toByteArray(); }
                if (read > maximum - body.size()) { throw tooLarge(); }
                body.write(buffer, 0, read);
            }
        }
    }

    private String line(boolean header) throws IOException, ClientException {
        deadline.beforeRead();
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(128);
        while (true) {
            int current = readByte();
            if (header && ++headerBytes > MAX_RESPONSE_HEADERS) { throw protocol(); }
            if (current == '\r') {
                if (readByte() != '\n') { throw protocol(); }
                if (header && ++headerBytes > MAX_RESPONSE_HEADERS) { throw protocol(); }
                return new String(bytes.toByteArray(), StandardCharsets.ISO_8859_1);
            }
            if ((current < 32 && current != '\t') || current == 127 || bytes.size() == MAX_LINE) { throw protocol(); }
            bytes.write(current);
        }
    }

    private int readByte() throws IOException {
        int value = input.read();
        if (value < 0) { throw new EOFException("incomplete HTTP framing"); }
        return value;
    }

    private static void extensions(String value) throws ClientException {
        int index = 0;
        while (index < value.length()) {
            if (value.charAt(index++) != ';') { throw protocol(); }
            int start = index;
            while (index < value.length() && tokenChar(value.charAt(index))) { index++; }
            if (start == index) { throw protocol(); }
            if (index == value.length() || value.charAt(index) == ';') { continue; }
            if (value.charAt(index++) != '=' || index == value.length()) { throw protocol(); }
            if (value.charAt(index) == '"') {
                index++;
                boolean ended = false;
                while (index < value.length()) {
                    char current = value.charAt(index++);
                    if (current == '"') { ended = true; break; }
                    if (current == '\\') {
                        if (index == value.length()) { throw protocol(); }
                        current = value.charAt(index++);
                    }
                    if (current < 32 || current == 127) { throw protocol(); }
                }
                if (!ended) { throw protocol(); }
            } else {
                start = index;
                while (index < value.length() && tokenChar(value.charAt(index))) { index++; }
                if (start == index) { throw protocol(); }
            }
        }
    }

    static long number(String text, int radix, long maximum) throws ClientException {
        if (text == null || text.isEmpty()) { throw protocol(); }
        long value = 0L;
        for (int index = 0; index < text.length(); index++) {
            char current = text.charAt(index);
            int digit = current >= '0' && current <= '9' ? current - '0'
                    : current >= 'a' && current <= 'f' ? current - 'a' + 10
                    : current >= 'A' && current <= 'F' ? current - 'A' + 10 : -1;
            if (digit < 0 || digit >= radix || value > (maximum - digit) / radix) { throw protocol(); }
            value = value * radix + digit;
        }
        return value;
    }

    static boolean token(String value) {
        if (value == null || value.isEmpty()) { return false; }
        for (int index = 0; index < value.length(); index++) {
            if (!tokenChar(value.charAt(index))) { return false; }
        }
        return true;
    }

    private static boolean tokenChar(char value) {
        return value >= '0' && value <= '9' || value >= 'a' && value <= 'z'
                || value >= 'A' && value <= 'Z' || "!#$%&'*+-.^_`|~".indexOf(value) >= 0;
    }

    static boolean headerValue(String value) {
        if (value == null) { return false; }
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (current < 32 || current == 127) { return false; }
        }
        return true;
    }

    private static boolean singleValue(String name) {
        return "content-length".equals(name) || "transfer-encoding".equals(name) || "content-type".equals(name)
                || "content-encoding".equals(name) || "x-cognivium-protocol-version".equals(name)
                || "x-request-id".equals(name);
    }

    private static boolean forbiddenTrailer(String name) {
        return singleValue(name) || "host".equals(name) || "connection".equals(name)
                || "trailer".equals(name) || "authorization".equals(name) || "proxy-authorization".equals(name)
                || "www-authenticate".equals(name) || "proxy-authenticate".equals(name) || "location".equals(name);
    }

    private static String trimOws(String value) {
        int start = 0, end = value.length();
        while (start < end && (value.charAt(start) == ' ' || value.charAt(start) == '\t')) { start++; }
        while (end > start && (value.charAt(end - 1) == ' ' || value.charAt(end - 1) == '\t')) { end--; }
        return value.substring(start, end);
    }

    private static boolean containsToken(String value, String expected) {
        if (value == null) { return false; }
        for (String token : value.split(",")) { if (expected.equalsIgnoreCase(token.trim())) { return true; } }
        return false;
    }

    static ClientException protocol() {
        return new ClientException(ClientException.Kind.PROTOCOL, "invalid HTTP response framing");
    }
    static ClientException tooLarge() {
        return new ClientException(ClientException.Kind.RESPONSE_TOO_LARGE, "response exceeds configured byte limit");
    }
    private static ClientException invalid() {
        return new ClientException(ClientException.Kind.INVALID_REQUEST, "invalid HTTP request framing");
    }

    static final class Result {
        final TransportResponse response;
        final boolean reusable;
        Result(TransportResponse response, boolean reusable) { this.response = response; this.reusable = reusable; }
    }
}
