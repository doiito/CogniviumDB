package io.cogniviumdb;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** Closed, tenant-checked summaries of durable Query pages. */
public final class QueryAuditReadPage {
    private final BigInteger throughSeq;
    private final List<Entry> entries;
    private final BigInteger nextAfterSeq;

    QueryAuditReadPage(BigInteger head, List<Entry> values, BigInteger cursor) {
        throughSeq = head; entries = Collections.unmodifiableList(new ArrayList<Entry>(values)); nextAfterSeq = cursor;
    }
    public BigInteger throughSeq() { return throughSeq; }
    public List<Entry> entries() { return entries; }
    public BigInteger nextAfterSeq() { return nextAfterSeq; }

    public static final class Entry {
        private final Event audit;
        private final Page page;
        Entry(Event event, Page proof) { audit = event; page = proof; }
        public Event audit() { return audit; }
        public Page page() { return page; }
    }

    public static final class Event {
        private final String id;
        private final String tenantId;
        private final String action;
        private final String subject;
        private final String outcome;
        private final BigInteger timestamp;
        private final BigInteger commitSeq;
        Event(String identifier, String tenant, String kind, String actor, String result,
                BigInteger time, BigInteger sequence) {
            id = identifier; tenantId = tenant; action = kind; subject = actor;
            outcome = result; timestamp = time; commitSeq = sequence;
        }
        public String id() { return id; }
        public String tenantId() { return tenantId; }
        public String action() { return action; }
        public String subject() { return subject; }
        public String outcome() { return outcome; }
        public BigInteger timestamp() { return timestamp; }
        public BigInteger commitSeq() { return commitSeq; }
    }

    public static final class RuleStamp {
        private final BigInteger generation;
        private final List<Integer> digest;
        RuleStamp(BigInteger version, List<Integer> bytes) { generation = version; digest = bytes; }
        public BigInteger generation() { return generation; }
        public List<Integer> digest() { return digest; }
    }

    public static final class Page {
        private final String executionId;
        private final long pageOrdinal;
        private final List<Integer> identityDigest;
        private final RuleStamp ruleStamp;
        private final List<Integer> authorizationDigest;
        private final List<Integer> planDigest;
        private final BigInteger snapshotSeq;
        private final List<Integer> requestDigest;
        private final String publication;
        private final long rowCount;
        private final List<Integer> resultDigest;
        Page(String execution, long ordinal, List<Integer> identity, RuleStamp stamp, List<Integer> authorization,
                List<Integer> plan, BigInteger snapshot, List<Integer> request, String mode,
                long rows, List<Integer> result) {
            executionId = execution; pageOrdinal = ordinal; identityDigest = identity; ruleStamp = stamp;
            authorizationDigest = authorization; planDigest = plan; snapshotSeq = snapshot;
            requestDigest = request; publication = mode; rowCount = rows; resultDigest = result;
        }
        public String executionId() { return executionId; }
        public long pageOrdinal() { return pageOrdinal; }
        public List<Integer> identityDigest() { return identityDigest; }
        public RuleStamp ruleStamp() { return ruleStamp; }
        public List<Integer> authorizationDigest() { return authorizationDigest; }
        public List<Integer> planDigest() { return planDigest; }
        public BigInteger snapshotSeq() { return snapshotSeq; }
        public List<Integer> requestDigest() { return requestDigest; }
        public String publication() { return publication; }
        public long rowCount() { return rowCount; }
        public List<Integer> resultDigest() { return resultDigest; }
    }
}
