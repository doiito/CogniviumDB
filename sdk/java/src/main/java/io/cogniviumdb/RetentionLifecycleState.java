package io.cogniviumdb;

/** Logical lifecycle state, independent from the runtime serving phase. */
public enum RetentionLifecycleState {
    BUILDING("building"), READY("ready"), ACTIVE("active"), RETIRED("retired"),
    RECLAIMED("reclaimed"), FAILED("failed");

    private final String wireValue;
    RetentionLifecycleState(String value) { wireValue = value; }
    public String wireValue() { return wireValue; }
    static RetentionLifecycleState parse(Object value) throws ClientException {
        for (RetentionLifecycleState state : values()) {
            if (state.wireValue.equals(value)) { return state; }
        }
        throw RetentionCodec.protocol();
    }
}
