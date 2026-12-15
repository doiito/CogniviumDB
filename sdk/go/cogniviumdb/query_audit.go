package cogniviumdb

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"strings"
)

// QueryAuditReadRequest selects one bounded, tenant-authorized audit page.
// Retain ThroughSeq from the first response when reading subsequent pages.
type QueryAuditReadRequest struct {
	ThroughSeq           *uint64
	AfterSeq             uint64
	MaxRows              int
	MaxMaterializedBytes int
	DeadlineMs           uint64
}

type QueryAuditReadPage struct {
	ThroughSeq   uint64
	Entries      []QueryAuditReadEntry
	NextAfterSeq *uint64
}

type QueryAuditReadEntry struct {
	Audit QueryAuditEvent
	Page  QueryAuditPage
}

type QueryAuditEvent struct {
	ID        string
	TenantID  string
	Action    string
	Subject   string
	Outcome   string
	Timestamp int64
	CommitSeq uint64
}

type QueryAuditPage struct {
	ExecutionID         string
	PageOrdinal         uint32
	IdentityDigest      [32]byte
	RuleStamp           QueryAuditRuleStamp
	AuthorizationDigest [32]byte
	PlanDigest          [32]byte
	SnapshotSeq         uint64
	RequestDigest       [32]byte
	Publication         string
	RowCount            uint32
	ResultDigest        [32]byte
}

type QueryAuditRuleStamp struct {
	Generation uint64
	Digest     [32]byte
}

func queryAuditProtocol() error {
	return &ClientError{Kind: FailureProtocol, Message: "Query audit response violates its page contract"}
}

func (request QueryAuditReadRequest) validate() error {
	if request.MaxRows < 1 || request.MaxRows > 256 || request.MaxMaterializedBytes < 1 ||
		request.MaxMaterializedBytes > 16*1024*1024 || request.DeadlineMs < 1 || request.DeadlineMs > 30000 ||
		request.ThroughSeq != nil && request.AfterSeq > *request.ThroughSeq {
		return invalidRequest("Query audit read exceeds its row, byte, cursor or deadline bound")
	}
	return nil
}

func QueryAuditHistoryEndpoint(request QueryAuditReadRequest) (Endpoint, error) {
	if err := request.validate(); err != nil {
		return Endpoint{}, err
	}
	path := fmt.Sprintf("/v1/audit/query-pages?after_seq=%d&max_rows=%d&max_materialized_bytes=%d&deadline_ms=%d",
		request.AfterSeq, request.MaxRows, request.MaxMaterializedBytes, request.DeadlineMs)
	if request.ThroughSeq != nil {
		path += fmt.Sprintf("&through_seq=%d", *request.ThroughSeq)
	}
	return fixed(http.MethodGet, path, false, bodyForbidden), nil
}

// QueryAuditHistory verifies a closed response against an independently expected
// tenant. The check is protocol consistency, not source WAL attestation.
func (client *Client) QueryAuditHistory(ctx context.Context, request QueryAuditReadRequest, expectedTenant string) (*QueryAuditReadPage, error) {
	if expectedTenant == "" {
		return nil, invalidRequest("expected Query audit tenant is empty")
	}
	if request.ThroughSeq != nil {
		through := *request.ThroughSeq
		request.ThroughSeq = &through
	}
	endpoint, err := QueryAuditHistoryEndpoint(request)
	if err != nil {
		return nil, err
	}
	response, err := client.Do(ctx, endpoint, nil, RequestOptions{})
	if err != nil {
		return nil, err
	}
	value, err := decodeExactJSONWithLimits(response.Body, int(client.config.maxResponseBytes), 131072, 16, true)
	if err != nil {
		return nil, queryAuditProtocol()
	}
	page, err := parseQueryAuditReadPage(value)
	if err != nil || page.validate(request, expectedTenant) != nil {
		return nil, queryAuditProtocol()
	}
	return &page, nil
}

func queryAuditObject(value any, fields ...string) (map[string]any, error) {
	object, ok := value.(map[string]any)
	if !ok || len(object) != len(fields) {
		return nil, queryAuditProtocol()
	}
	for _, field := range fields {
		if _, exists := object[field]; !exists {
			return nil, queryAuditProtocol()
		}
	}
	return object, nil
}

func queryAuditUint(value any) (uint64, error) {
	number, ok := value.(uint64)
	if !ok {
		return 0, queryAuditProtocol()
	}
	return number, nil
}

func queryAuditUint32(value any) (uint32, error) {
	number, err := queryAuditUint(value)
	if err != nil || number > math.MaxUint32 {
		return 0, queryAuditProtocol()
	}
	return uint32(number), nil
}

func queryAuditString(value any) (string, error) {
	text, ok := value.(string)
	if !ok {
		return "", queryAuditProtocol()
	}
	return text, nil
}

func queryAuditDigest(value any) ([32]byte, error) {
	var digest [32]byte
	array, ok := value.([]any)
	if !ok || len(array) != len(digest) {
		return digest, queryAuditProtocol()
	}
	for index, item := range array {
		byteValue, err := queryAuditUint(item)
		if err != nil || byteValue > 255 {
			return digest, queryAuditProtocol()
		}
		digest[index] = byte(byteValue)
	}
	return digest, nil
}

func queryAuditOptionalSeq(value any) (*uint64, error) {
	if value == nil {
		return nil, nil
	}
	number, err := queryAuditUint(value)
	if err != nil {
		return nil, err
	}
	return &number, nil
}

func parseQueryAuditReadPage(value any) (QueryAuditReadPage, error) {
	object, err := queryAuditObject(value, "through_seq", "entries", "next_after_seq")
	if err != nil {
		return QueryAuditReadPage{}, err
	}
	through, err := queryAuditUint(object["through_seq"])
	if err != nil {
		return QueryAuditReadPage{}, err
	}
	entries, ok := object["entries"].([]any)
	if !ok || len(entries) > 256 {
		return QueryAuditReadPage{}, queryAuditProtocol()
	}
	next, err := queryAuditOptionalSeq(object["next_after_seq"])
	if err != nil {
		return QueryAuditReadPage{}, err
	}
	page := QueryAuditReadPage{ThroughSeq: through, Entries: make([]QueryAuditReadEntry, 0, len(entries)), NextAfterSeq: next}
	for _, item := range entries {
		entry, err := parseQueryAuditEntry(item)
		if err != nil {
			return QueryAuditReadPage{}, err
		}
		page.Entries = append(page.Entries, entry)
	}
	return page, nil
}

func parseQueryAuditEntry(value any) (QueryAuditReadEntry, error) {
	object, err := queryAuditObject(value, "audit", "page")
	if err != nil {
		return QueryAuditReadEntry{}, err
	}
	audit, err := parseQueryAuditEvent(object["audit"])
	if err != nil {
		return QueryAuditReadEntry{}, err
	}
	page, err := parseQueryAuditPage(object["page"])
	if err != nil {
		return QueryAuditReadEntry{}, err
	}
	return QueryAuditReadEntry{Audit: audit, Page: page}, nil
}

func parseQueryAuditEvent(value any) (QueryAuditEvent, error) {
	object, ok := value.(map[string]any)
	if !ok {
		return QueryAuditEvent{}, queryAuditProtocol()
	}
	if hook, exists := object["hook"]; exists {
		if hook != nil {
			return QueryAuditEvent{}, queryAuditProtocol()
		}
		delete(object, "hook")
	}
	object, err := queryAuditObject(object, "id", "tenant_id", "action", "subject", "object_ids", "outcome", "timestamp", "commit_seq")
	if err != nil {
		return QueryAuditEvent{}, err
	}
	id, err := queryAuditString(object["id"])
	if err != nil {
		return QueryAuditEvent{}, err
	}
	tenant, err := queryAuditString(object["tenant_id"])
	if err != nil {
		return QueryAuditEvent{}, err
	}
	action, err := queryAuditString(object["action"])
	if err != nil {
		return QueryAuditEvent{}, err
	}
	subject, err := queryAuditString(object["subject"])
	if err != nil {
		return QueryAuditEvent{}, err
	}
	outcome, err := queryAuditString(object["outcome"])
	if err != nil {
		return QueryAuditEvent{}, err
	}
	objectIDs, ok := object["object_ids"].([]any)
	if !ok || len(objectIDs) != 0 {
		return QueryAuditEvent{}, queryAuditProtocol()
	}
	var timestamp int64
	switch value := object["timestamp"].(type) {
	case int64:
		timestamp = value
	case uint64:
		if value > math.MaxInt64 {
			return QueryAuditEvent{}, queryAuditProtocol()
		}
		timestamp = int64(value)
	default:
		return QueryAuditEvent{}, queryAuditProtocol()
	}
	seq, err := queryAuditUint(object["commit_seq"])
	if err != nil {
		return QueryAuditEvent{}, err
	}
	return QueryAuditEvent{ID: id, TenantID: tenant, Action: action, Subject: subject, Outcome: outcome, Timestamp: timestamp, CommitSeq: seq}, nil
}

func parseQueryAuditPage(value any) (QueryAuditPage, error) {
	object, err := queryAuditObject(value, "execution_id", "page_ordinal", "identity_digest", "rule_stamp", "authorization_digest", "plan_digest", "snapshot_seq", "request_digest", "publication", "row_count", "result_digest")
	if err != nil {
		return QueryAuditPage{}, err
	}
	stamp, err := queryAuditObject(object["rule_stamp"], "generation", "digest")
	if err != nil {
		return QueryAuditPage{}, err
	}
	page := QueryAuditPage{}
	if page.ExecutionID, err = queryAuditString(object["execution_id"]); err != nil {
		return QueryAuditPage{}, err
	}
	if page.PageOrdinal, err = queryAuditUint32(object["page_ordinal"]); err != nil {
		return QueryAuditPage{}, err
	}
	if page.IdentityDigest, err = queryAuditDigest(object["identity_digest"]); err != nil {
		return QueryAuditPage{}, err
	}
	if page.RuleStamp.Generation, err = queryAuditUint(stamp["generation"]); err != nil {
		return QueryAuditPage{}, err
	}
	if page.RuleStamp.Digest, err = queryAuditDigest(stamp["digest"]); err != nil {
		return QueryAuditPage{}, err
	}
	if page.AuthorizationDigest, err = queryAuditDigest(object["authorization_digest"]); err != nil {
		return QueryAuditPage{}, err
	}
	if page.PlanDigest, err = queryAuditDigest(object["plan_digest"]); err != nil {
		return QueryAuditPage{}, err
	}
	if page.SnapshotSeq, err = queryAuditUint(object["snapshot_seq"]); err != nil {
		return QueryAuditPage{}, err
	}
	if page.RequestDigest, err = queryAuditDigest(object["request_digest"]); err != nil {
		return QueryAuditPage{}, err
	}
	if page.Publication, err = queryAuditString(object["publication"]); err != nil {
		return QueryAuditPage{}, err
	}
	if page.RowCount, err = queryAuditUint32(object["row_count"]); err != nil {
		return QueryAuditPage{}, err
	}
	if page.ResultDigest, err = queryAuditDigest(object["result_digest"]); err != nil {
		return QueryAuditPage{}, err
	}
	return page, nil
}

func (page QueryAuditReadPage) validate(request QueryAuditReadRequest, tenant string) error {
	if page.ThroughSeq < request.AfterSeq || request.ThroughSeq != nil && page.ThroughSeq != *request.ThroughSeq ||
		len(page.Entries) > request.MaxRows || page.NextAfterSeq != nil && len(page.Entries) == 0 {
		return queryAuditProtocol()
	}
	previous := request.AfterSeq
	identities := make(map[string]struct{}, len(page.Entries))
	for _, entry := range page.Entries {
		audit, receipt := entry.Audit, entry.Page
		identity := fmt.Sprintf("%s:%d", receipt.ExecutionID, receipt.PageOrdinal)
		if audit.CommitSeq <= previous || audit.CommitSeq > page.ThroughSeq || audit.TenantID != tenant ||
			audit.Action != "query_page_prepared" || audit.Outcome != "committed" || audit.Subject == "" ||
			len(audit.Subject) > 512 || strings.TrimSpace(audit.Subject) != audit.Subject ||
			containsControl(audit.Subject) ||
			audit.ID != "query-audit:"+identity || receipt.SnapshotSeq >= audit.CommitSeq ||
			receipt.RowCount > 10000 || receipt.Publication != "atomic" && receipt.Publication != "materialized_page" && receipt.Publication != "streaming_page" ||
			receipt.Publication == "atomic" && receipt.PageOrdinal != 0 || !validQueryAuditExecutionID(receipt.ExecutionID) {
			return queryAuditProtocol()
		}
		if _, duplicate := identities[identity]; duplicate {
			return queryAuditProtocol()
		}
		identities[identity] = struct{}{}
		previous = audit.CommitSeq
	}
	if page.NextAfterSeq != nil && *page.NextAfterSeq != previous {
		return queryAuditProtocol()
	}
	return nil
}

func validQueryAuditExecutionID(value string) bool {
	if len(value) != 32 {
		return false
	}
	for index := 0; index < len(value); index++ {
		byteValue := value[index]
		if byteValue < '0' || byteValue > '9' {
			if byteValue < 'a' || byteValue > 'f' {
				return false
			}
		}
	}
	return true
}
