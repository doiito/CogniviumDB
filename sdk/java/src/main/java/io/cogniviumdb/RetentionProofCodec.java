package io.cogniviumdb;

import java.util.Map;

/** Bounded closed-proof syntax path shared by receipts, progress and inspection. */
final class RetentionProofCodec {
    private RetentionProofCodec() {}
    static Map<String, Object> exact(byte[] body) throws ClientException {
        return exact(body, 2048);
    }
    static Map<String, Object> exact(byte[] body, int maximum) throws ClientException {
        if (body == null || body.length > maximum) { throw RetentionCodec.protocol(); }
        // Excludes non-ASCII hexadecimal escapes before the exact integer parser.
        try { RawJsonObject.validate(CogniviumClient.decodeUtf8(body), maximum); }
        catch (ClientException error) { throw RetentionCodec.protocol(); }
        return JsonObjectParser.parseExact(body);
    }
}
