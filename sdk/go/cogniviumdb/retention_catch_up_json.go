package cogniviumdb

import "encoding/json"

func validRetentionSession(value string) bool {
	if len(value) != 32 {
		return false
	}
	for _, digit := range value {
		if !(digit >= '0' && digit <= '9' || digit >= 'a' && digit <= 'f') {
			return false
		}
	}
	return true
}
func (request RetentionCatchUpRequest) MarshalJSON() ([]byte, error) {
	limits := NewRetentionSwitchRequest(nil)
	limits.Limits = request.Limits
	if request.Generation == 0 || validateRetentionSwitchSnapshot(limits) != nil {
		return nil, invalidRequest("invalid catch-up prepare request")
	}
	type wire RetentionCatchUpRequest
	return json.Marshal(wire(request))
}
func (request *RetentionCatchUpRequest) UnmarshalJSON(body []byte) error {
	invalid := func() error { return invalidRequest("invalid bounded catch-up prepare request") }
	if request == nil || len(body) > 4096 {
		return invalid()
	}
	value, err := decodeExactJSON(body)
	if err != nil {
		return invalid()
	}
	root, err := retentionObject(value, []string{"generation"}, nil, nil, []string{"limits"})
	if err != nil || root["generation"].(uint64) == 0 {
		return invalid()
	}
	limits, err := parseRetentionSwitchLimits(root["limits"])
	if err != nil {
		return invalid()
	}
	*request = RetentionCatchUpRequest{Generation: root["generation"].(uint64), Limits: limits}
	return nil
}
func (request RetentionCatchUpSessionRequest) MarshalJSON() ([]byte, error) {
	if !validRetentionSession(request.Session) {
		return nil, invalidRequest("invalid catch-up session")
	}
	type wire RetentionCatchUpSessionRequest
	return json.Marshal(wire(request))
}
func (request RetentionCatchUpSessionSwitchRequest) MarshalJSON() ([]byte, error) {
	if !request.explicitCAS || !validRetentionSession(request.Session) || request.expectedActive != nil && *request.expectedActive == 0 {
		return nil, invalidRequest("explicit catch-up session CAS required")
	}
	return json.Marshal(struct {
		Session        string  `json:"session"`
		ExpectedActive *uint64 `json:"expected_active"`
	}{request.Session, request.ExpectedActive()})
}
