package io.cogniviumdb;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class SchemaCatalogPage {
    private final List<Map<String, Object>> rows;
    private final BigInteger revision;
    private final int examined;
    private final String continuation;

    SchemaCatalogPage(List<Map<String, Object>> values, BigInteger version, int scanned,
            String cursor) {
        ArrayList<Map<String, Object>> copy = new ArrayList<Map<String, Object>>(values.size());
        for (Map<String, Object> row : values) {
            copy.add(Collections.unmodifiableMap(new LinkedHashMap<String, Object>(row)));
        }
        rows = Collections.unmodifiableList(copy);
        revision = version;
        examined = scanned;
        continuation = cursor;
    }

    public List<Map<String, Object>> rows() { return rows; }
    public BigInteger revision() { return revision; }
    public int examined() { return examined; }
    public String continuation() { return continuation; }
}
