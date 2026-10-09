package io.cogniviumdb;

import java.math.BigInteger;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

public final class RetentionHealthResponse {
    private final Map<String, Object> values;
    private final RetentionRuntimePhase phase;
    RetentionHealthResponse(Map<String, Object> source, RetentionRuntimePhase runtime) {
        values = Collections.unmodifiableMap(new LinkedHashMap<String, Object>(source));
        phase = runtime;
    }
    public BigInteger catalogRevision() { return (BigInteger) values.get("catalog_revision"); }
    public BigInteger totalGenerations() { return (BigInteger) values.get("total_generations"); }
    public BigInteger building() { return (BigInteger) values.get("building"); }
    public BigInteger ready() { return (BigInteger) values.get("ready"); }
    public BigInteger active() { return (BigInteger) values.get("active"); }
    public BigInteger retired() { return (BigInteger) values.get("retired"); }
    public BigInteger reclaimed() { return (BigInteger) values.get("reclaimed"); }
    public BigInteger failed() { return (BigInteger) values.get("failed"); }
    public BigInteger providerConfigBytes() { return (BigInteger) values.get("provider_config_bytes"); }
    public BigInteger referencedArtifactBytes() { return (BigInteger) values.get("referenced_artifact_bytes"); }
    public BigInteger catalogActiveGeneration() { return (BigInteger) values.get("catalog_active_generation"); }
    public BigInteger runtimeGeneration() { return (BigInteger) values.get("runtime_generation"); }
    public BigInteger runtimeDurableHead() { return (BigInteger) values.get("runtime_durable_head"); }
    public RetentionRuntimePhase runtimePhase() { return phase; }
    public boolean runtimeHasError() { return ((Boolean) values.get("runtime_has_error")).booleanValue(); }
}
