package io.cogniviumdb;

final class BearerCredentials {
    static final int MINIMUM_BYTES = 8;
    static final int MAXIMUM_BYTES = 16 * 1024;

    private BearerCredentials() {}

    static boolean valid(String value) {
        if (value == null || value.length() < MINIMUM_BYTES || value.length() > MAXIMUM_BYTES) {
            return false;
        }
        for (int index = 0; index < value.length(); index++) {
            char current = value.charAt(index);
            boolean alpha = current >= 'a' && current <= 'z'
                    || current >= 'A' && current <= 'Z';
            boolean digit = current >= '0' && current <= '9';
            boolean punctuation = current == '-' || current == '.' || current == '_'
                    || current == '~' || current == '+' || current == '/';
            if (!alpha && !digit && !punctuation) {
                return false;
            }
        }
        return true;
    }
}
