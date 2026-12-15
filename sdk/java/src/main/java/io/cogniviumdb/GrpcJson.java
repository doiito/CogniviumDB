package io.cogniviumdb;

import java.io.ByteArrayOutputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

final class GrpcJson {
    private static final int MAXIMUM_DEPTH = 128;
    private static final int MAXIMUM_NODES = 1000000;
    private static final int MAXIMUM_NUMBER_BYTES = 128;

    private GrpcJson() {}

    static byte[] encodeQuery(Map<String, Object> query) throws ClientException {
        return encodeQuery(query, ClientConfig.MAX_MESSAGE_BYTES);
    }

    static byte[] encodeQuery(Map<String, Object> query, int maximumBytes)
            throws ClientException {
        if (query == null || maximumBytes < 1 || maximumBytes > ClientConfig.MAX_MESSAGE_BYTES) {
            throw invalid("gRPC query must be a non-null bounded object");
        }
        Encoder encoder = new Encoder(maximumBytes);
        encoder.value(query, 0);
        return encoder.bytes();
    }

    static QueryPage decodePage(byte[] input, int maximumBytes) throws ClientException {
        Map<String, Object> object = JsonObjectParser.parseGeneralExact(
                input, maximumBytes, MAXIMUM_NODES, MAXIMUM_DEPTH);
        if (!object.containsKey("rows")
                || !object.containsKey("continuation") || !object.containsKey("complete")) {
            throw protocol("gRPC query page has an invalid shape");
        }
        Object rawRows = object.get("rows");
        Object rawContinuation = object.get("continuation");
        Object rawComplete = object.get("complete");
        if (!(rawRows instanceof List) || !(rawComplete instanceof Boolean)) {
            throw protocol("gRPC query page has invalid rows or continuation");
        }
        String continuation = null;
        if (rawContinuation != null) {
            if (!(rawContinuation instanceof String)) {
                throw protocol("gRPC query page has invalid rows or continuation");
            }
            continuation = (String) rawContinuation;
            if (!validUnicode(continuation)
                    || continuation.getBytes(StandardCharsets.UTF_8).length > 128) {
                throw protocol("gRPC query page has invalid rows or continuation");
            }
        }
        boolean complete = ((Boolean) rawComplete).booleanValue();
        if (complete ? continuation != null : continuation == null || continuation.isEmpty()) {
            throw protocol("gRPC query page has invalid rows or continuation");
        }
        Counter counter = new Counter();
        Object frozen = freeze(rawRows, 0, counter);
        @SuppressWarnings("unchecked")
        List<Object> rows = (List<Object>) frozen;
        return new QueryPage(rows, continuation, complete);
    }

    private static Object freeze(Object value, int depth, Counter counter)
            throws ClientException {
        if (++counter.nodes > MAXIMUM_NODES || depth > MAXIMUM_DEPTH) {
            throw protocol("gRPC query page JSON structure exceeds its boundary");
        }
        if (value == null || value instanceof Boolean || value instanceof BigInteger
                || value instanceof BigDecimal) {
            return value;
        }
        if (value instanceof String) {
            if (!validUnicode((String) value)) {
                throw protocol("gRPC query page contains invalid Unicode");
            }
            return value;
        }
        if (value instanceof List) {
            if (depth >= MAXIMUM_DEPTH) {
                throw protocol("gRPC query page JSON structure exceeds its boundary");
            }
            ArrayList<Object> output = new ArrayList<Object>();
            for (Object child : (List<?>) value) {
                output.add(freeze(child, depth + 1, counter));
            }
            return Collections.unmodifiableList(output);
        }
        if (value instanceof Map) {
            if (depth >= MAXIMUM_DEPTH) {
                throw protocol("gRPC query page JSON structure exceeds its boundary");
            }
            LinkedHashMap<String, Object> output = new LinkedHashMap<String, Object>();
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                if (!(entry.getKey() instanceof String)
                        || !validUnicode((String) entry.getKey())) {
                    throw protocol("gRPC query page contains an invalid object key");
                }
                output.put((String) entry.getKey(), freeze(entry.getValue(), depth + 1, counter));
            }
            return Collections.unmodifiableMap(output);
        }
        throw protocol("gRPC query page contains an unsupported JSON value");
    }

    private static boolean validUnicode(String value) {
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            if (Character.isHighSurrogate(current)) {
                if (++index >= value.length()
                        || !Character.isLowSurrogate(value.charAt(index))) {
                    return false;
                }
            } else if (Character.isLowSurrogate(current)) {
                return false;
            }
        }
        return true;
    }

    private static ClientException invalid(String message) {
        return new ClientException(ClientException.Kind.INVALID_REQUEST, message);
    }

    private static ClientException protocol(String message) {
        return new ClientException(ClientException.Kind.PROTOCOL, message);
    }

    private static final class Counter { int nodes; }

    private static final class EntryValue {
        private final String name;
        private final Object value;

        EntryValue(String name, Object value) {
            this.name = name;
            this.value = value;
        }
    }

    private static final class Encoder {
        private static final Comparator<EntryValue> KEY_ORDER = new Comparator<EntryValue>() {
            @Override
            public int compare(EntryValue left, EntryValue right) {
                int leftIndex = 0;
                int rightIndex = 0;
                while (leftIndex < left.name.length() && rightIndex < right.name.length()) {
                    int leftPoint = left.name.codePointAt(leftIndex);
                    int rightPoint = right.name.codePointAt(rightIndex);
                    if (leftPoint != rightPoint) { return leftPoint < rightPoint ? -1 : 1; }
                    leftIndex += Character.charCount(leftPoint);
                    rightIndex += Character.charCount(rightPoint);
                }
                return Integer.compare(left.name.length() - leftIndex,
                        right.name.length() - rightIndex);
            }
        };

        private final int maximumBytes;
        private final ByteArrayOutputStream output = new ByteArrayOutputStream();
        private final IdentityHashMap<Object, Boolean> active =
                new IdentityHashMap<Object, Boolean>();
        private int nodes;

        Encoder(int maximumBytes) { this.maximumBytes = maximumBytes; }

        byte[] bytes() { return output.toByteArray(); }

        void value(Object value, int depth) throws ClientException {
            if (++nodes > MAXIMUM_NODES || depth > MAXIMUM_DEPTH) {
                throw invalid("gRPC query JSON structure exceeds its boundary");
            }
            if (value == null) { ascii("null"); return; }
            if (value instanceof Boolean) {
                ascii(((Boolean) value).booleanValue() ? "true" : "false");
                return;
            }
            if (value instanceof String) { string((String) value); return; }
            if (value instanceof Byte || value instanceof Short || value instanceof Integer
                    || value instanceof Long || value instanceof BigInteger
                    || value instanceof BigDecimal || value instanceof Float
                    || value instanceof Double) {
                number(value);
                return;
            }
            if (value instanceof Map) { object((Map<?, ?>) value, depth); return; }
            if (value instanceof List) { array((List<?>) value, depth); return; }
            throw invalid("gRPC query contains an unsupported JSON value");
        }

        private void object(Map<?, ?> value, int depth) throws ClientException {
            enter(value, depth);
            try {
                ArrayList<EntryValue> entries = new ArrayList<EntryValue>();
                Set<String> names = new HashSet<String>();
                for (Map.Entry<?, ?> entry : value.entrySet()) {
                    if (!(entry.getKey() instanceof String)) {
                        throw invalid("gRPC query object keys must be strings");
                    }
                    String name = (String) entry.getKey();
                    if (!validUnicode(name) || !names.add(name)) {
                        throw invalid("gRPC query object keys must be unique valid Unicode");
                    }
                    entries.add(new EntryValue(name, entry.getValue()));
                }
                Collections.sort(entries, KEY_ORDER);
                single('{');
                for (int index = 0; index < entries.size(); index++) {
                    if (index != 0) { single(','); }
                    EntryValue entry = entries.get(index);
                    string(entry.name);
                    single(':');
                    value(entry.value, depth + 1);
                }
                single('}');
            } finally {
                active.remove(value);
            }
        }

        private void array(List<?> value, int depth) throws ClientException {
            enter(value, depth);
            try {
                single('[');
                for (int index = 0; index < value.size(); index++) {
                    if (index != 0) { single(','); }
                    value(value.get(index), depth + 1);
                }
                single(']');
            } finally {
                active.remove(value);
            }
        }

        private void enter(Object value, int depth) throws ClientException {
            if (depth >= MAXIMUM_DEPTH || active.put(value, Boolean.TRUE) != null) {
                throw invalid("gRPC query JSON structure exceeds its boundary");
            }
        }

        private void number(Object value) throws ClientException {
            String encoded;
            if (value instanceof Float) {
                float item = ((Float) value).floatValue();
                if (Float.isNaN(item) || Float.isInfinite(item)) {
                    throw invalid("gRPC query numbers must be finite");
                }
                encoded = Float.toString(item);
            } else if (value instanceof Double) {
                double item = ((Double) value).doubleValue();
                if (Double.isNaN(item) || Double.isInfinite(item)) {
                    throw invalid("gRPC query numbers must be finite");
                }
                encoded = Double.toString(item);
            } else {
                encoded = value.toString();
            }
            if (encoded.length() > MAXIMUM_NUMBER_BYTES) {
                throw invalid("gRPC query number exceeds its boundary");
            }
            ascii(encoded);
        }

        private void string(String value) throws ClientException {
            if (!validUnicode(value)) {
                throw invalid("gRPC query strings must be valid Unicode");
            }
            single('"');
            for (int index = 0; index < value.length(); index++) {
                char current = value.charAt(index);
                switch (current) {
                    case '"': ascii("\\\""); break;
                    case '\\': ascii("\\\\"); break;
                    case '\b': ascii("\\b"); break;
                    case '\f': ascii("\\f"); break;
                    case '\n': ascii("\\n"); break;
                    case '\r': ascii("\\r"); break;
                    case '\t': ascii("\\t"); break;
                    default:
                        if (current < 0x20) {
                            ascii(String.format("\\u%04x", Integer.valueOf(current)));
                        } else if (current < 0x80) {
                            single(current);
                        } else {
                            int point = Character.codePointAt(value, index);
                            if (Character.charCount(point) == 2) { index++; }
                            utf8(point);
                        }
                }
            }
            single('"');
        }

        private void utf8(int point) throws ClientException {
            if (point <= 0x7ff) {
                single(0xc0 | point >>> 6);
                single(0x80 | point & 0x3f);
            } else if (point <= 0xffff) {
                single(0xe0 | point >>> 12);
                single(0x80 | point >>> 6 & 0x3f);
                single(0x80 | point & 0x3f);
            } else {
                single(0xf0 | point >>> 18);
                single(0x80 | point >>> 12 & 0x3f);
                single(0x80 | point >>> 6 & 0x3f);
                single(0x80 | point & 0x3f);
            }
        }

        private void ascii(String value) throws ClientException {
            for (int index = 0; index < value.length(); index++) {
                single(value.charAt(index));
            }
        }

        private void single(int value) throws ClientException {
            if (output.size() >= maximumBytes) {
                throw new ClientException(ClientException.Kind.REQUEST_TOO_LARGE,
                        "gRPC request exceeds its configured byte boundary");
            }
            output.write(value);
        }
    }
}
