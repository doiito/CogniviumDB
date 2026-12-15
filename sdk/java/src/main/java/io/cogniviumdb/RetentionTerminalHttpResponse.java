package io.cogniviumdb;

/** The original durable receipt is not a this-attempt physical progress report. */
public final class RetentionTerminalHttpResponse {
    private final RetentionTerminalResponse receipt;
    private final RetentionTerminalProgress progress;
    RetentionTerminalHttpResponse(RetentionTerminalResponse value,RetentionTerminalProgress observation) { receipt=value;progress=observation; }
    public RetentionTerminalResponse receipt() { return receipt; }
    public RetentionTerminalProgress physicalProgress() { return progress; }
}
