package io.cogniviumdb;

import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;

/** Bounded syntax-only validation: no DOM, numeric conversion or duplicate-key rewriting. */
final class RawJsonObject {
    private static final String[] LITERALS = {"true", "false", "null"};
    private final String input;
    private int position;
    private RawJsonObject(String value) { input = value; }
    static ClientException invalid() {
        return new ClientException(ClientException.Kind.INVALID_REQUEST, "invalid bounded retention request");
    }
    static byte[] utf8(String value, int maximum) throws ClientException {
        if (value == null || value.isEmpty() || value.length() > maximum) { throw invalid(); }
        try {
            java.nio.ByteBuffer buffer = StandardCharsets.UTF_8.newEncoder()
                    .onMalformedInput(CodingErrorAction.REPORT).onUnmappableCharacter(CodingErrorAction.REPORT)
                    .encode(CharBuffer.wrap(value));
            if (buffer.remaining() > maximum) { throw invalid(); }
            byte[] bytes = new byte[buffer.remaining()]; buffer.get(bytes); return bytes;
        } catch (CharacterCodingException error) { throw invalid(); }
    }
    static byte[] validate(String value) throws ClientException {
        return validate(value, 65536);
    }
    static byte[] validate(String value, int maximum) throws ClientException {
        byte[] bytes = utf8(value, maximum);
        RawJsonObject parser = new RawJsonObject(value);
        parser.space();
        if (parser.position == value.length() || value.charAt(parser.position) != '{') { throw invalid(); }
        parser.value(0); parser.space();
        if (parser.position != value.length()) { throw invalid(); }
        return bytes;
    }
    private void value(int depth) throws ClientException {
        space();
        if (position >= input.length()) { throw invalid(); }
        char current = input.charAt(position);
        if (current == '{' || current == '[') {
            if (depth >= 128) { throw invalid(); }
            boolean object = current == '{'; position++; space();
            char end = object ? '}' : ']';
            if (consume(end)) { return; }
            while (true) {
                if (object) { space(); string(); space(); require(':'); }
                value(depth + 1); space();
                if (consume(end)) { return; }
                require(',');
            }
        }
        if (current == '"') { string(); return; }
        for (String literal : LITERALS) {
            if (input.startsWith(literal, position)) { position += literal.length(); return; }
        }
        consume('-');
        if (consume('0')) {
            if (position < input.length() && digit(input.charAt(position))) { throw invalid(); }
        } else { digits(); }
        if (consume('.')) { digits(); }
        if (consume('e') || consume('E')) {
            if (!consume('+')) { consume('-'); }
            digits();
        }
    }
    private void string() throws ClientException {
        require('"');
        while (position < input.length()) {
            char current = input.charAt(position++);
            if (current == '"') { return; }
            if (current < 32) { throw invalid(); }
            if (current == '\\') {
                if (position >= input.length()) { throw invalid(); }
                char escaped = input.charAt(position++);
                if (escaped == 'u') {
                    for (int index = 0; index < 4; index++) {
                        if (position >= input.length()) { throw invalid(); }
                        char hex = input.charAt(position++);
                        if (!(digit(hex) || hex >= 'a' && hex <= 'f' || hex >= 'A' && hex <= 'F')) { throw invalid(); }
                    }
                } else if ("\"\\/bfnrt".indexOf(escaped) < 0) { throw invalid(); }
            }
        }
        throw invalid();
    }
    private void digits() throws ClientException {
        int start = position;
        while (position < input.length() && digit(input.charAt(position))) { position++; }
        if (start == position) { throw invalid(); }
    }
    private static boolean digit(char value) { return value >= '0' && value <= '9'; }
    private void space() {
        while (position < input.length() && " \n\r\t".indexOf(input.charAt(position)) >= 0) { position++; }
    }
    private boolean consume(char value) {
        if (position < input.length() && input.charAt(position) == value) { position++; return true; }
        return false;
    }
    private void require(char value) throws ClientException { if (!consume(value)) { throw invalid(); } }
}
