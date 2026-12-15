package io.cogniviumdb;

public final class GrpcServerException extends Exception {
    private static final long serialVersionUID = 1L;

    private final GrpcStatus status;
    private final boolean retryable;
    private final String resourceCode;

    GrpcServerException(GrpcStatus status, boolean retryable, String resourceCode,
                        Throwable cause) {
        super(message(status, resourceCode), cause);
        this.status = status;
        this.retryable = retryable;
        this.resourceCode = resourceCode;
    }

    public GrpcStatus getStatus() { return status; }
    public boolean isRetryable() { return retryable; }
    public String getResourceCode() { return resourceCode; }

    private static String message(GrpcStatus status, String resourceCode) {
        String base = "CogniviumDB gRPC " + status.name();
        return resourceCode == null ? base : base + " (" + resourceCode + ")";
    }
}
