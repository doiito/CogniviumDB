package io.cogniviumdb;

public enum QueryExecution {
    MATERIALIZED(1),
    STREAMING(2),
    AUTO(3);

    private final int wireValue;

    QueryExecution(int wireValue) {
        this.wireValue = wireValue;
    }

    int wireValue() {
        return wireValue;
    }
}
