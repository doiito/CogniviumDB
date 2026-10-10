//! Path is the only target identity; explicit CAS is required even when null.
use serde::{Deserialize, Serialize};

use crate::{RetentionSwitchLimits, RetentionSwitchRequest};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionSwitchBody {
    #[serde(deserialize_with = "super::switch::required_optional_generation")]
    pub expected_active: Option<u64>,
    #[serde(default)]
    pub limits: RetentionSwitchLimits,
}

impl RetentionSwitchBody {
    pub fn into_request(self, generation: u64) -> RetentionSwitchRequest {
        RetentionSwitchRequest {
            generation,
            expected_active: self.expected_active,
            limits: self.limits,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_null_and_maximum_u64_roundtrip_and_bind_only_path_identity() {
        for body in [
            r#"{"expected_active":null}"#,
            r#"{"expected_active":18446744073709551614}"#,
        ] {
            let body: RetentionSwitchBody = serde_json::from_str(body).unwrap();
            assert_eq!(
                serde_json::from_str::<RetentionSwitchBody>(&serde_json::to_string(&body).unwrap())
                    .unwrap(),
                body
            );
            let request = body.into_request(u64::MAX);
            assert_eq!(request.generation, u64::MAX);
            assert_eq!(request.expected_active, body.expected_active);
            assert_eq!(request.limits, RetentionSwitchLimits::default());
            request.validate(false).unwrap();
        }
    }

    #[test]
    fn unknown_duplicate_missing_noninteger_and_overflow_fields_are_rejected() {
        for body in [
            "{}",
            r#"{"expected_active":null,"generation":1}"#,
            r#"{"expected_active":null,"expected_active":2}"#,
            r#"{"expected_active":-1}"#,
            r#"{"expected_active":1.5}"#,
            r#"{"expected_active":18446744073709551616}"#,
            r#"{"expected_active":"1"}"#,
            r#"{"expected_active":null,"limits":null}"#,
            r#"{"expected_active":null,"limits":{"head":1}}"#,
            r#"{"expected_active":null,"limits":{"deadline_ms":1,"deadline_ms":2}}"#,
            r#"{"expected_active":null,"limits":{"maximum_candidates":18446744073709551616}}"#,
            r#"{"expected_active":null,"limits":{"maximum_tail_commits":-1}}"#,
        ] {
            assert!(
                serde_json::from_str::<RetentionSwitchBody>(body).is_err(),
                "{body}"
            );
        }
    }

    #[test]
    fn mapped_body_uses_original_identity_rollback_and_limits_validation() {
        for (body, generation, rollback) in [
            (r#"{"expected_active":null}"#, 0, false),
            (r#"{"expected_active":null}"#, 1, true),
            (r#"{"expected_active":0}"#, 1, false),
            (r#"{"expected_active":1}"#, 1, false),
            (
                r#"{"expected_active":null,"limits":{"maximum_candidates":0}}"#,
                1,
                false,
            ),
            (
                r#"{"expected_active":null,"limits":{"maximum_tail_commits":65}}"#,
                1,
                false,
            ),
        ] {
            assert!(
                serde_json::from_str::<RetentionSwitchBody>(body)
                    .unwrap()
                    .into_request(generation)
                    .validate(rollback)
                    .is_err()
            );
        }
    }
}
