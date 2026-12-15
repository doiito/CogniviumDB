package io.cogniviumdb;

public enum RetentionTerminalKind {
    RECLAIM_RETIRED("reclaim_retired"), DISCARD_FAILED("discard_failed");
    private final String wire;
    RetentionTerminalKind(String value) { wire=value; }
    public String wireValue() { return wire; }
}
