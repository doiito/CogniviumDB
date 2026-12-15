package io.cogniviumdb;

import java.util.List;

public final class QueryPage {
    private final List<Object> rows;
    private final String continuation;
    private final boolean complete;

    QueryPage(List<Object> rows, String continuation, boolean complete) {
        this.rows = rows;
        this.continuation = continuation;
        this.complete = complete;
    }

    public List<Object> getRows() { return rows; }
    public String getContinuation() { return continuation; }
    public boolean isComplete() { return complete; }
}
