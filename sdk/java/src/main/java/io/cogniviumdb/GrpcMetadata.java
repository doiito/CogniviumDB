package io.cogniviumdb;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.hc.core5.http.Header;
import org.apache.hc.core5.http.HttpResponse;
import org.apache.hc.core5.http.ProtocolVersion;

final class GrpcMetadata {
    private static final int MAXIMUM_HEADER_PAIRS = 64;
    private static final int MAXIMUM_HEADER_VALUE_BYTES = 8192;
    private static final Set<String> RESOURCE_CODES = Collections.unmodifiableSet(
            new HashSet<String>(Arrays.asList(
                    "QUERY_RESULT_MEMORY",
                    "QUERY_WIRE_MEMORY",
                    "QUERY_GRPC_FRAME_MEMORY",
                    "SECURITY_QUERY_BUDGET",
                    "SECURITY_QUERY_ROWS",
                    "QUERY_PAGE_CAPACITY",
                    "ORDERED_IDENTITY_STALE",
                    "OBJECT_POLICY_READ_BUSY",
                    "OBJECT_LABEL_READ_BUSY",
                    "OBJECT_SECURITY_HEALTH_BUSY")));

    private GrpcMetadata() {}

    static List<Header> validateInitial(HttpResponse response) throws ClientException {
        if (response == null || response.getCode() != 200) {
            throw protocol("gRPC response did not use HTTP status 200");
        }
        ProtocolVersion version = response.getVersion();
        if (version == null || version.getMajor() != 2) {
            throw protocol("gRPC response did not use HTTP/2");
        }
        List<Header> headers = snapshot(response.getHeaders());
        validateBlock(headers);
        HeaderValue contentType = single(headers, "content-type");
        if (!contentType.present) {
            throw protocol("gRPC response omitted a canonical content type");
        }
        String mediaType = contentType.value;
        int separator = mediaType.indexOf(';');
        if (separator >= 0) { mediaType = mediaType.substring(0, separator); }
        mediaType = mediaType.trim().toLowerCase(Locale.ROOT);
        if (!("application/grpc".equals(mediaType)
                || "application/grpc+proto".equals(mediaType))) {
            throw protocol("gRPC response has an invalid content type");
        }
        HeaderValue encoding = single(headers, "grpc-encoding");
        if (encoding.present && !"identity".equals(encoding.value)) {
            throw protocol("compressed gRPC responses are not accepted");
        }
        return headers;
    }

    static Exception terminal(List<? extends Header> initial,
                              List<? extends Header> trailers) throws ClientException {
        List<Header> initialCopy = snapshot(initial);
        List<Header> trailerCopy = snapshot(trailers);
        validateBlock(initialCopy);
        validateBlock(trailerCopy);
        HeaderValue initialStatus = single(initialCopy, "grpc-status");
        HeaderValue trailerStatus = single(trailerCopy, "grpc-status");
        if (initialStatus.present && trailerStatus.present) {
            return protocol("gRPC response repeated its terminal status");
        }
        HeaderValue status = trailerStatus.present ? trailerStatus : initialStatus;
        List<Header> source = trailerStatus.present ? trailerCopy : initialCopy;
        if (!status.present) {
            return protocol("gRPC response omitted a canonical terminal status");
        }
        int code = canonicalStatus(status.value);
        if (code < 0) {
            return protocol("gRPC response terminal status is not canonical");
        }
        if (code == 0) { return null; }
        if (code == 1) {
            return new ClientException(ClientException.Kind.CANCELLED,
                    "gRPC query request was cancelled");
        }
        if (code == 4) {
            return new ClientException(ClientException.Kind.TIMEOUT,
                    "gRPC query request deadline expired");
        }
        GrpcStatus grpcStatus = GrpcStatus.fromCode(code);
        String resourceCode = null;
        if (grpcStatus == GrpcStatus.RESOURCE_EXHAUSTED) {
            HeaderValue message = single(source, "grpc-message");
            if (message.present && message.value.length() <= 256) {
                String decoded = decodeMessage(message.value);
                if (decoded != null && RESOURCE_CODES.contains(decoded)) {
                    resourceCode = decoded;
                }
            }
        }
        boolean retryable = grpcStatus == GrpcStatus.ABORTED
                || grpcStatus == GrpcStatus.RESOURCE_EXHAUSTED
                || grpcStatus == GrpcStatus.UNAVAILABLE;
        return new GrpcServerException(grpcStatus, retryable, resourceCode, null);
    }

    private static List<Header> snapshot(Header[] headers) throws ClientException {
        return snapshot(headers == null ? Collections.<Header>emptyList()
                : Arrays.asList(headers));
    }

    private static List<Header> snapshot(List<? extends Header> headers)
            throws ClientException {
        if (headers == null) {
            return Collections.emptyList();
        }
        if (headers.size() > MAXIMUM_HEADER_PAIRS) {
            throw protocol("gRPC response header count exceeded its boundary");
        }
        ArrayList<Header> output = new ArrayList<Header>(headers.size());
        output.addAll(headers);
        return Collections.unmodifiableList(output);
    }

    private static void validateBlock(List<? extends Header> headers) throws ClientException {
        if (headers.size() > MAXIMUM_HEADER_PAIRS) {
            throw protocol("gRPC response header count exceeded its boundary");
        }
        Set<String> names = new HashSet<String>();
        for (Header header : headers) {
            if (header == null || header.getName() == null || header.getValue() == null) {
                throw protocol("gRPC response contains an invalid header");
            }
            String name = header.getName().toLowerCase(Locale.ROOT);
            String value = header.getValue();
            if (!names.add(name)) {
                throw protocol("gRPC response repeated a header value");
            }
            if (value.length() > MAXIMUM_HEADER_VALUE_BYTES || containsControl(value)) {
                throw protocol("gRPC response header value exceeded its boundary");
            }
        }
    }

    private static HeaderValue single(List<? extends Header> headers, String name)
            throws ClientException {
        for (Header header : headers) {
            if (name.equalsIgnoreCase(header.getName())) {
                String value = header.getValue();
                if (value.isEmpty() || value.length() > MAXIMUM_HEADER_VALUE_BYTES
                        || containsControl(value)) {
                    throw protocol("gRPC response has an invalid " + name);
                }
                return new HeaderValue(true, value);
            }
        }
        return new HeaderValue(false, "");
    }

    private static int canonicalStatus(String value) {
        if (value.length() == 1 && value.charAt(0) >= '0' && value.charAt(0) <= '9') {
            return value.charAt(0) - '0';
        }
        if (value.length() == 2 && value.charAt(0) == '1'
                && value.charAt(1) >= '0' && value.charAt(1) <= '6') {
            return 10 + value.charAt(1) - '0';
        }
        return -1;
    }

    private static String decodeMessage(String value) {
        ByteArrayOutputStream output = new ByteArrayOutputStream(value.length());
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (current == '%') {
                if (index + 2 >= value.length()) { return null; }
                int upper = Character.digit(value.charAt(++index), 16);
                int lower = Character.digit(value.charAt(++index), 16);
                if (upper < 0 || lower < 0) { return null; }
                output.write(upper * 16 + lower);
            } else if (current <= 0x7f) {
                output.write(current);
            } else {
                return null;
            }
        }
        try {
            return CogniviumClient.decodeUtf8(output.toByteArray());
        } catch (ClientException ignored) {
            return null;
        }
    }

    private static boolean containsControl(String value) {
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (current < 0x20 || current == 0x7f) { return true; }
        }
        return false;
    }

    private static ClientException protocol(String message) {
        return new ClientException(ClientException.Kind.PROTOCOL, message);
    }

    private static final class HeaderValue {
        private final boolean present;
        private final String value;

        HeaderValue(boolean present, String value) {
            this.present = present;
            this.value = value;
        }
    }
}
