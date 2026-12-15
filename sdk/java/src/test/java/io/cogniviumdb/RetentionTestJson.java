package io.cogniviumdb;

import java.util.List;
import java.util.Map;

/** Test-only serializer: can deliberately emit invalid numeric DTOs and escaped surrogates. */
final class RetentionTestJson {
    private RetentionTestJson() {}
    static String json(Object value) {
        if (value == null) { return "null"; }
        if (value instanceof String) {
            StringBuilder output = new StringBuilder("\"");
            for (char current : ((String) value).toCharArray()) {
                if (current == '"' || current == '\\') { output.append('\\').append(current); }
                else if (current < 32 || Character.isSurrogate(current)) { output.append(String.format("\\u%04x", Integer.valueOf(current))); }
                else { output.append(current); }
            }
            return output.append('"').toString();
        }
        if (value instanceof Map) {
            StringBuilder output = new StringBuilder("{");
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                if (output.length() > 1) { output.append(','); }
                output.append(json(entry.getKey())).append(':').append(json(entry.getValue()));
            }
            return output.append('}').toString();
        }
        if (value instanceof List) {
            StringBuilder output = new StringBuilder("[");
            for (Object entry : (List<?>) value) {
                if (output.length() > 1) { output.append(','); } output.append(json(entry));
            }
            return output.append(']').toString();
        }
        return value.toString();
    }
}
