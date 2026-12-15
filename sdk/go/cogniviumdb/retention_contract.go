package cogniviumdb

import (
	"strings"
	"unicode/utf8"
)

func validRetentionTrace(trace string) bool {
	if len(trace) < 1 || len(trace) > 128 || !utf8.ValidString(trace) || strings.TrimSpace(trace) != trace {
		return false
	}
	for _, value := range trace {
		if value < 32 || value == 127 {
			return false
		}
	}
	return true
}
func validateRetentionWriteOptions(options RequestOptions) error {
	key := options.IdempotencyKey
	if strings.TrimSpace(key) != key || !retentionASCII(key, 512, func(value byte) bool { return value >= 32 && value < 127 }) {
		return invalidRequest("invalid retention idempotency key")
	}
	return nil
}
func parseRetentionInspectionLimits(value any) (RetentionInspectionLimits, error) {
	m, err := retentionObject(value, []string{"deadline_ms", "maximum_candidates", "maximum_logical_io_bytes", "maximum_device_io_bytes", "maximum_metadata_operations"}, nil, nil, nil)
	if err != nil || m["deadline_ms"].(uint64) > 604800000 {
		return RetentionInspectionLimits{}, retentionProtocol()
	}
	result := RetentionInspectionLimits{DeadlineMs: int(m["deadline_ms"].(uint64)), MaximumCandidates: m["maximum_candidates"].(uint64),
		MaximumLogicalIOBytes: m["maximum_logical_io_bytes"].(uint64), MaximumDeviceIOBytes: m["maximum_device_io_bytes"].(uint64), MaximumMetadataOperations: m["maximum_metadata_operations"].(uint64)}
	if result.validate() != nil {
		return RetentionInspectionLimits{}, retentionProtocol()
	}
	return result, nil
}
