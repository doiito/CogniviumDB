package io.cogniviumdb;

import java.math.BigInteger;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class JsonObjectParser {
    private static final int MAX_DEPTH = 32;
    static final BigInteger U64_MAX = new BigInteger("18446744073709551615");
    private static final BigInteger I64_MIN = new BigInteger("-9223372036854775808");

    private final String input;
    private final boolean exact;
    private final boolean signedNumbers;
    private final boolean generalNumbers;
    private final int maximumNodes;
    private final int maximumDepth;
    private int position;
    private int nodes;

    private JsonObjectParser(String input) {
        this(input, false);
    }

    private JsonObjectParser(String input, boolean exact) {
        this(input, exact, false, false, 16384, 16);
    }

    private JsonObjectParser(String input, boolean exact, boolean signed, boolean general,
            int nodesLimit, int depthLimit) {
        this.input = input;
        this.exact = exact;
        this.signedNumbers = signed;
        this.generalNumbers = general;
        this.maximumNodes = nodesLimit;
        this.maximumDepth = depthLimit;
    }

    static Map<String, Object> parse(String input) throws ClientException {
        return parseObject(new JsonObjectParser(input));
    }

    static Map<String, Object> parseExact(byte[] input) throws ClientException {
        return parseExact(input, 131072, 16384, false);
    }

    static Map<String, Object> parseExact(byte[] input, int maximumBytes, int maximumNodes,
            boolean signedNumbers) throws ClientException {
        if (input == null || maximumBytes < 1 || maximumNodes < 1 || input.length > maximumBytes) {
            throw protocol("exact JSON byte bound");
        }
        return parseObject(new JsonObjectParser(CogniviumClient.decodeUtf8(input), true,
                signedNumbers, false, maximumNodes, 16));
    }

    static Map<String, Object> parseGeneralExact(byte[] input, int maximumBytes,
            int maximumNodes, int maximumDepth) throws ClientException {
        if (input == null || maximumBytes < 1 || maximumNodes < 1 || maximumDepth < 1
                || input.length == 0 || input.length > maximumBytes) {
            throw protocol("general JSON byte bound");
        }
        return parseObject(new JsonObjectParser(CogniviumClient.decodeUtf8(input), true,
                true, true, maximumNodes, maximumDepth));
    }

    private static Map<String, Object> parseObject(JsonObjectParser parser) throws ClientException {
        Object value = parser.value(0);
        parser.space();
        if (parser.position != parser.input.length() || !(value instanceof Map)) {
            throw protocol("expected one JSON object");
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> object = (Map<String, Object>) value;
        return object;
    }

    private Object value(int depth) throws ClientException {
        if (depth > (exact ? maximumDepth : MAX_DEPTH) || (exact && ++nodes > maximumNodes)) {
            throw protocol("JSON structure exceeds bound");
        }
        space();
        if (position >= input.length()) {
            throw protocol("unexpected end of JSON");
        }
        char current = input.charAt(position);
        if (exact && depth >= maximumDepth && (current == '{' || current == '[')) {
            throw protocol("JSON container depth exceeds bound");
        }
        if (current == '{') {
            return object(depth + 1);
        }
        if (current == '[') {
            return array(depth + 1);
        }
        if (current == '"') {
            return string();
        }
        if (starts("true")) {
            position += 4;
            return Boolean.TRUE;
        }
        if (starts("false")) {
            position += 5;
            return Boolean.FALSE;
        }
        if (starts("null")) {
            position += 4;
            return null;
        }
        return number();
    }

    private Map<String, Object> object(int depth) throws ClientException {
        position++;
        LinkedHashMap<String, Object> output = new LinkedHashMap<String, Object>();
        space();
        if (consume('}')) {
            return output;
        }
        while (true) {
            space();
            if (position >= input.length() || input.charAt(position) != '"') {
                throw protocol("JSON object key must be a string");
            }
            String key = string();
            if (output.containsKey(key)) {
                throw protocol("duplicate JSON object key");
            }
            space();
            require(':');
            Object value = value(depth);
            if (output.containsKey(key)) {
                throw protocol("duplicate JSON object key");
            }
            output.put(key, value);
            space();
            if (consume('}')) {
                return output;
            }
            require(',');
        }
    }

    private List<Object> array(int depth) throws ClientException {
        position++;
        ArrayList<Object> output = new ArrayList<Object>();
        space();
        if (consume(']')) {
            return output;
        }
        while (true) {
            output.add(value(depth));
            space();
            if (consume(']')) {
                return output;
            }
            require(',');
        }
    }

    private String string() throws ClientException {
        require('"');
        StringBuilder output = new StringBuilder();
        while (position < input.length()) {
            char current = input.charAt(position++);
            if (current == '"') {
                return output.toString();
            }
            if (current == '\\') {
                if (position >= input.length()) {
                    throw protocol("truncated JSON escape");
                }
                escape(output, input.charAt(position++));
            } else {
                if (current < 0x20) {
                    throw protocol("control character in JSON string");
                }
                output.append(current);
            }
        }
        throw protocol("unterminated JSON string");
    }

    private void escape(StringBuilder output, char escaped) throws ClientException {
        switch (escaped) {
            case '"': output.append('"'); return;
            case '\\': output.append('\\'); return;
            case '/': output.append('/'); return;
            case 'b': output.append('\b'); return;
            case 'f': output.append('\f'); return;
            case 'n': output.append('\n'); return;
            case 'r': output.append('\r'); return;
            case 't': output.append('\t'); return;
            case 'u': unicode(output); return;
            default: throw protocol("unknown JSON escape");
        }
    }

    private void unicode(StringBuilder output) throws ClientException {
        char first = unicodeUnit();
        if (Character.isHighSurrogate(first)) {
            if (position + 2 > input.length() || input.charAt(position) != '\\' || input.charAt(position + 1) != 'u') {
                throw protocol("unpaired high surrogate");
            }
            position += 2;
            char second = unicodeUnit();
            if (!Character.isLowSurrogate(second)) {
                throw protocol("invalid surrogate pair");
            }
            output.append(first).append(second);
        } else if (Character.isLowSurrogate(first)) {
            throw protocol("unpaired low surrogate");
        } else {
            output.append(first);
        }
    }

    private char unicodeUnit() throws ClientException {
        if (position + 4 > input.length()) {
            throw protocol("truncated unicode escape");
        }
        int value = 0;
        for (int index = 0; index < 4; index++) {
            int digit = Character.digit(input.charAt(position++), 16);
            if (digit < 0) {
                throw protocol("invalid unicode escape");
            }
            value = value * 16 + digit;
        }
        return (char) value;
    }

    private Object number() throws ClientException {
        int start = position;
        consume('-');
        if (position >= input.length()) {
            throw protocol("JSON number requires a digit");
        }
        if (consume('0')) {
            if (position < input.length() && isDigit(input.charAt(position))) {
                throw protocol("JSON number has a leading zero");
            }
        } else {
            digits();
        }
        if (consume('.')) {
            digits();
        }
        if (consume('e') || consume('E')) {
            if (!consume('+')) {
                consume('-');
            }
            digits();
        }
        String number = input.substring(start, position);
        if (!exact) { return number; }
        if (generalNumbers) {
            if (number.length() > 128) { throw protocol("JSON number exceeds bound"); }
            try {
                return number.indexOf('.') >= 0 || number.indexOf('e') >= 0 || number.indexOf('E') >= 0
                        ? new BigDecimal(number) : new BigInteger(number);
            } catch (NumberFormatException error) {
                throw protocol("invalid JSON number");
            }
        }
        if (number.length() > 20) { throw protocol("integer exceeds u64"); }
        if (signedNumbers && number.startsWith("-")) {
            if ("-0".equals(number)) { throw protocol("negative zero is not canonical"); }
            for (int index = 1; index < number.length(); index++) {
                if (!isDigit(number.charAt(index))) { throw protocol("integer required"); }
            }
            BigInteger signed = new BigInteger(number);
            if (signed.compareTo(I64_MIN) < 0) { throw protocol("integer below i64"); }
            return signed;
        }
        for (int index = 0; index < number.length(); index++) {
            if (!isDigit(number.charAt(index))) {
                throw protocol("unsigned integer required");
            }
        }
        BigInteger value = new BigInteger(number);
        if (value.compareTo(U64_MAX) > 0) {
            throw protocol("integer exceeds u64");
        }
        return value;
    }

    private void digits() throws ClientException {
        int start = position;
        while (position < input.length() && isDigit(input.charAt(position))) {
            position++;
        }
        if (start == position) {
            throw protocol("JSON number requires a digit");
        }
    }

    private static boolean isDigit(char value) {
        return value >= '0' && value <= '9';
    }

    private void space() {
        while (position < input.length()) {
            char current = input.charAt(position);
            if (current != ' ' && current != '\n' && current != '\r' && current != '\t') {
                return;
            }
            position++;
        }
    }

    private boolean starts(String value) {
        return input.regionMatches(position, value, 0, value.length());
    }

    private boolean consume(char expected) {
        if (position < input.length() && input.charAt(position) == expected) {
            position++;
            return true;
        }
        return false;
    }

    private void require(char expected) throws ClientException {
        if (!consume(expected)) {
            throw protocol("expected '" + expected + "'");
        }
    }

    private static ClientException protocol(String message) {
        return new ClientException(ClientException.Kind.PROTOCOL, message);
    }
}
