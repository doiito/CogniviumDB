package cogniviumdb

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
)

const (
	maxPathSegmentBytes = 4096
	maxQueryValueBytes  = 16 * 1024
)

type bodyPolicy uint8

const (
	bodyRequired bodyPolicy = iota + 1
	bodyForbidden
)

type Endpoint struct {
	method              string
	pathAndQuery        string
	requiresIdempotency bool
	requiresApproval    bool
	bodyPolicy          bodyPolicy
	maxResponseBytes    int64
}

func IngestEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/knowledge/external-observations", true, bodyRequired)
}

func GraphRAGEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/retrieval/graph-rag", false, bodyRequired)
}

func BuildIndexGenerationEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/indexes/generations", true, bodyRequired)
}

func ActiveIndexGenerationEndpoint(indexID string) (Endpoint, error) {
	return indexEndpoint(indexID, "active-generation", http.MethodGet, false, bodyForbidden)
}

func IndexGenerationEndpoint(indexID string, generation uint64) (Endpoint, error) {
	if generation == 0 {
		return Endpoint{}, errors.New("index generation must be nonzero")
	}
	return indexEndpoint(indexID, fmt.Sprintf("generations/%d", generation), http.MethodGet, false, bodyForbidden)
}

func ActivateIndexGenerationEndpoint(indexID string) (Endpoint, error) {
	return indexEndpoint(indexID, "activate", http.MethodPost, true, bodyRequired)
}

func RollbackIndexGenerationEndpoint(indexID string) (Endpoint, error) {
	return indexEndpoint(indexID, "rollback", http.MethodPost, true, bodyRequired)
}

func ReclaimIndexGenerationsEndpoint(indexID string) (Endpoint, error) {
	return indexEndpoint(indexID, "reclaim", http.MethodPost, true, bodyRequired)
}

func indexEndpoint(indexID, suffix, method string, keyed bool, policy bodyPolicy) (Endpoint, error) {
	segment, err := encodeComponent(indexID, maxPathSegmentBytes, "index ID")
	if err != nil {
		return Endpoint{}, err
	}
	return fixed(method, "/v1/indexes/"+segment+"/"+suffix, keyed, policy), nil
}

func VerifyAnswerEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/knowledge/verify-answer", false, bodyRequired)
}

func BatchTransitionClaimsEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/knowledge/claims/batch-transitions", true, bodyRequired)
}

func OpenContradictionEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/knowledge/contradictions", true, bodyRequired)
}

func ResolveContradictionEndpoint(id string) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "contradiction ID")
	if err != nil {
		return Endpoint{}, err
	}
	return fixed(http.MethodPost, "/v1/knowledge/contradictions/"+segment+"/resolutions", true, bodyRequired), nil
}

func GetContradictionEndpoint(id string, snapshotSeq *uint64) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "contradiction ID")
	if err != nil {
		return Endpoint{}, err
	}
	path := "/v1/knowledge/contradictions/" + segment
	if snapshotSeq != nil {
		path += fmt.Sprintf("?snapshot_seq=%d", *snapshotSeq)
	}
	return fixed(http.MethodGet, path, false, bodyForbidden), nil
}

func ContradictionsForClaimEndpoint(claimID string, includeResolved bool, after string, maxRows int) (Endpoint, error) {
	claim, err := encodeComponent(claimID, maxQueryValueBytes, "Claim ID")
	if err != nil {
		return Endpoint{}, err
	}
	if maxRows < 1 || maxRows > 256 {
		return Endpoint{}, errors.New("contradiction max_rows must be within 1..256")
	}
	path := fmt.Sprintf("/v1/knowledge/contradictions?claim_id=%s&include_resolved=%t&max_rows=%d", claim, includeResolved, maxRows)
	if after != "" {
		cursor, err := encodeComponent(after, maxQueryValueBytes, "contradiction cursor")
		if err != nil {
			return Endpoint{}, err
		}
		path += "&after=" + cursor
	}
	return fixed(http.MethodGet, path, false, bodyForbidden), nil
}

func QueryEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/query", false, bodyRequired)
}

func QuerySQLEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/query/sql", false, bodyRequired)
}

func QueryPageEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/query/pages", false, bodyRequired)
}

func UpsertResourceEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/resources", true, bodyRequired)
}

func GetResourceEndpoint(id string, snapshotSeq *uint64) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "resource ID")
	if err != nil {
		return Endpoint{}, err
	}
	path := "/v1/resources/" + segment
	if snapshotSeq != nil {
		path += fmt.Sprintf("?snapshot_seq=%d", *snapshotSeq)
	}
	return fixed(http.MethodGet, path, false, bodyForbidden), nil
}

func DeleteResourceEndpoint(id string) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "resource ID")
	if err != nil {
		return Endpoint{}, err
	}
	return fixed(http.MethodDelete, "/v1/resources/"+segment, true, bodyRequired), nil
}

func SearchResourcesEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/resources/search", false, bodyRequired)
}

func ReapRetainedArtifactsEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/resources/maintenance/reap-retained", false, bodyRequired)
}

func GetDeletionRecordEndpoint(id string) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "deletion ID")
	if err != nil {
		return Endpoint{}, err
	}
	return fixed(http.MethodGet, "/v1/resources/deletions/"+segment, false, bodyForbidden), nil
}

func EstablishDeletionHoldEndpoint(id string) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "deletion ID")
	if err != nil {
		return Endpoint{}, err
	}
	return approval("/v1/resources/deletions/" + segment + "/hold/establish"), nil
}

func ReleaseDeletionHoldEndpoint(id string) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "deletion ID")
	if err != nil {
		return Endpoint{}, err
	}
	return approval("/v1/resources/deletions/" + segment + "/hold/release"), nil
}

func UpsertMemoryEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/memories", true, bodyRequired)
}

func SearchMemoriesEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/memories/search", false, bodyRequired)
}

func ReapExpiredMemoriesEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/memories/maintenance/reap-expired", true, bodyRequired)
}

func ListMemoriesEndpoint(agentID string) (Endpoint, error) {
	if agentID == "" {
		return fixed(http.MethodGet, "/v1/memories", false, bodyForbidden), nil
	}
	value, err := encodeComponent(agentID, maxQueryValueBytes, "agent ID")
	if err != nil {
		return Endpoint{}, err
	}
	return fixed(http.MethodGet, "/v1/memories?agent_id="+value, false, bodyForbidden), nil
}

func DeleteMemoryEndpoint(id string) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "memory ID")
	if err != nil {
		return Endpoint{}, err
	}
	return fixed(http.MethodDelete, "/v1/memories/"+segment, true, bodyRequired), nil
}

func RecordMemoryFeedbackEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/memory-feedback", true, bodyRequired)
}

func RecordReviewedMemoryFeedbackEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/memory-feedback/reviewed", true, bodyRequired)
}

func SearchMemoryFeedbackEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/memory-feedback/search", false, bodyRequired)
}

func GetMemoryFeedbackEndpoint(id string) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "memory feedback ID")
	if err != nil {
		return Endpoint{}, err
	}
	return fixed(http.MethodGet, "/v1/memory-feedback/"+segment, false, bodyForbidden), nil
}

func AdjudicateMemoryFeedbackEndpoint(id string) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "memory feedback ID")
	if err != nil {
		return Endpoint{}, err
	}
	return fixed(http.MethodPost, "/v1/memory-feedback/"+segment+"/adjudications", true, bodyRequired), nil
}

func GetMemoryFeedbackAdjudicationEndpoint(id string) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "memory feedback ID")
	if err != nil {
		return Endpoint{}, err
	}
	return fixed(http.MethodGet, "/v1/memory-feedback/"+segment+"/adjudication", false, bodyForbidden), nil
}

func SearchMemoryFeedbackAdjudicationsEndpoint(id string) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "memory feedback ID")
	if err != nil {
		return Endpoint{}, err
	}
	return fixed(http.MethodPost, "/v1/memory-feedback/"+segment+"/adjudications/search", false, bodyRequired), nil
}

func ConsolidateMemoryEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/memory-consolidations", true, bodyRequired)
}

func GetMemoryConsolidationEndpoint(id string) (Endpoint, error) {
	segment, err := encodeComponent(id, maxPathSegmentBytes, "memory consolidation ID")
	if err != nil {
		return Endpoint{}, err
	}
	return fixed(http.MethodGet, "/v1/memory-consolidations/"+segment, false, bodyForbidden), nil
}

func OutboxEndpoint(consumer string, afterSeq *uint64, limit int) (Endpoint, error) {
	query := make([]string, 0, 3)
	if consumer != "" {
		value, err := encodeComponent(consumer, maxQueryValueBytes, "consumer")
		if err != nil {
			return Endpoint{}, err
		}
		query = append(query, "consumer="+value)
	}
	if afterSeq != nil {
		query = append(query, fmt.Sprintf("after_seq=%d", *afterSeq))
	}
	if limit != 0 {
		if limit < 1 || limit > 10_000 {
			return Endpoint{}, errors.New("outbox limit must be within 1..=10000")
		}
		query = append(query, fmt.Sprintf("limit=%d", limit))
	}
	path := "/v1/events/outbox"
	if len(query) != 0 {
		path += "?" + strings.Join(query, "&")
	}
	return fixed(http.MethodGet, path, false, bodyForbidden), nil
}

func AckOutboxEndpoint() Endpoint {
	return fixed(http.MethodPost, "/v1/events/outbox/ack", true, bodyRequired)
}

func fixed(method, path string, idempotency bool, policy bodyPolicy) Endpoint {
	return Endpoint{method: method, pathAndQuery: path, requiresIdempotency: idempotency, bodyPolicy: policy}
}

func approval(path string) Endpoint {
	return Endpoint{method: http.MethodPost, pathAndQuery: path, requiresApproval: true, bodyPolicy: bodyRequired}
}

func encodeComponent(value string, maximum int, name string) (string, error) {
	if len(value) == 0 || len(value) > maximum {
		return "", fmt.Errorf("%s must be 1..=%d bytes", name, maximum)
	}
	for index := 0; index < len(value); index++ {
		if value[index] < 0x20 || value[index] == 0x7f {
			return "", fmt.Errorf("%s must not contain control characters", name)
		}
	}
	const hexadecimal = "0123456789ABCDEF"
	var builder strings.Builder
	builder.Grow(len(value))
	for index := 0; index < len(value); index++ {
		valueByte := value[index]
		if isUnreserved(valueByte) || valueByte == ':' {
			builder.WriteByte(valueByte)
		} else {
			builder.WriteByte('%')
			builder.WriteByte(hexadecimal[valueByte>>4])
			builder.WriteByte(hexadecimal[valueByte&0x0f])
		}
	}
	return builder.String(), nil
}

func isUnreserved(value byte) bool {
	return value >= 'a' && value <= 'z' || value >= 'A' && value <= 'Z' || value >= '0' && value <= '9' || strings.ContainsRune("-._~", rune(value))
}
