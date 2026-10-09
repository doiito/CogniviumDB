package io.cogniviumdb;

public enum RetentionRuntimePhase {
    UNAVAILABLE("unavailable"), OPENING("opening"), ACTIVE("active"), FENCED("fenced");

    private final String wireValue;
    RetentionRuntimePhase(String value) { wireValue = value; }
    public String wireValue() { return wireValue; }
    static RetentionRuntimePhase parse(Object value) throws ClientException {
        for (RetentionRuntimePhase phase : values()) {
            if (phase.wireValue.equals(value)) { return phase; }
        }
        throw RetentionCodec.protocol();
    }
}
