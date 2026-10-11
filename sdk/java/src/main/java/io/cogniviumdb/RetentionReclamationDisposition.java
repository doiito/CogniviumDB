package io.cogniviumdb;

public enum RetentionReclamationDisposition {
    ELIGIBLE("eligible"), BUSY("busy"), GRACE_PENDING("grace_pending"), INCOMPATIBLE_LIFECYCLE("incompatible_lifecycle");
    private final String wire;
    RetentionReclamationDisposition(String value) { wire=value; }
    public String wireValue() { return wire; }
    static RetentionReclamationDisposition parse(Object value) throws ClientException {
        for (RetentionReclamationDisposition item:values()) { if(item.wire.equals(value)) { return item; } }
        throw RetentionCodec.protocol();
    }
}
