package io.cogniviumdb;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public final class RetentionReclamationPlanResponse {
    private final RetentionTerminalKind operation;
    private final BigInteger revision,head,grace;
    private final int examined;
    private final List<RetentionReclamationPlanRow> rows;
    private final String continuation;
    RetentionReclamationPlanResponse(RetentionTerminalKind kind,BigInteger version,BigInteger observed,BigInteger age,int work,List<RetentionReclamationPlanRow> values,String token) {
        operation=kind;revision=version;head=observed;grace=age;examined=work;
        rows=Collections.unmodifiableList(new ArrayList<RetentionReclamationPlanRow>(values));continuation=token;
    }
    public RetentionTerminalKind operation() { return operation; }
    public BigInteger revision() { return revision; }
    public BigInteger observedHead() { return head; }
    public BigInteger minimumRetiredCommits() { return grace; }
    public int examined() { return examined; }
    public List<RetentionReclamationPlanRow> rows() { return rows; }
    public String continuation() { return continuation; }
}
