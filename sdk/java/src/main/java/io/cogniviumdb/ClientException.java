package io.cogniviumdb;

public final class ClientException extends Exception {
    private static final long serialVersionUID = 1L;

    public enum Kind {
        CONFIGURATION,
        INVALID_REQUEST,
        CANCELLED,
        TIMEOUT,
        TRANSPORT,
        PROTOCOL,
        REQUEST_TOO_LARGE,
        RESPONSE_TOO_LARGE
    }

    private final Kind kind;

    public ClientException(Kind kind, String message) {
        super(message);
        this.kind = kind;
    }

    public ClientException(Kind kind, String message, Throwable cause) {
        super(message, cause);
        this.kind = kind;
    }

    public Kind getKind() {
        return kind;
    }
}
