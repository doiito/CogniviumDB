package io.cogniviumdb;

import java.util.Map;

/** Bounded closed-proof syntax path shared by receipts, progress and inspection. */
final class RetentionProofCodec {
    private RetentionProofCodec() {}
    static Map<String, Object> exact(byte[] body) throws ClientException {
        if (body.length > 2048) { throw RetentionCodec.protocol(); }
        // Excludes non-ASCII hexadecimal escapes before the exact integer parser.
        try { RawJsonObject.validate(CogniviumClient.decodeUtf8(body)); }
        catch (ClientException error) { throw RetentionCodec.protocol(); }
        return JsonObjectParser.parseExact(body);
    }
}
