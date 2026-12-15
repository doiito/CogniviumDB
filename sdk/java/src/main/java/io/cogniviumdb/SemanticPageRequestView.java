package io.cogniviumdb;

interface SemanticPageRequestView {
    String continuation();
    int limit();
    int maximumExamined();
    int maximumOutputBytes();
    int deadlineMillis();
}
