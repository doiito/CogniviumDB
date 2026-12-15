//! A fixed-head observation is serializable; the owning runtime capability is not.
use cognivium_common::Result;
use serde::{Deserialize, Serialize};

use crate::{RetentionLifecycleState, RetentionSwitchLimits, RetentionSwitchRequest};

pub const MAX_RETENTION_CATCH_UP_RESPONSE_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionCatchUpRequest {
    pub generation: u64,
    #[serde(default)]
    pub limits: RetentionSwitchLimits,
}

impl RetentionCatchUpRequest {
    pub fn validate(self) -> Result<()> {
        RetentionSwitchRequest {
            generation: self.generation,
            expected_active: None,
            limits: self.limits,
        }
        .validate(false)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionCatchUpResponse {
    pub generation: u64,
    pub state: RetentionLifecycleState,
    pub base_seq: u64,
    pub catalog_revision: u64,
    pub observed_head: u64,
    pub full_artifact: bool,
    pub checked_artifacts: u64,
    pub checked_dependencies: u64,
    pub checked_pages: u64,
    pub checked_bytes: u64,
    pub examined_commits: u64,
    pub applied_commits: u64,
    pub applied_mutations: u64,
    pub examined_candidates: u64,
    pub logical_io_bytes: u64,
    pub device_read_bytes: u64,
    pub device_write_bytes: u64,
    pub device_metadata_operations: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_u64_generation_defaults_and_complete_roundtrip() {
        let request: RetentionCatchUpRequest =
            serde_json::from_str(r#"{"generation":18446744073709551615}"#).unwrap();
        request.validate().unwrap();
        assert_eq!(request.generation, u64::MAX);
        assert_eq!(request.limits, RetentionSwitchLimits::default());
        assert_eq!(
            serde_json::from_str::<RetentionCatchUpRequest>(
                &serde_json::to_string(&request).unwrap()
            )
            .unwrap(),
            request
        );
    }

    #[test]
    fn closed_request_rejects_missing_unknown_duplicate_float_and_overflow() {
        for text in [
            "{}",
            r#"{"generation":1,"generation":2}"#,
            r#"{"generation":1,"generatio\u006e":2}"#,
            r#"{"generation":1,"head":4}"#,
            r#"{"generation":1.0}"#,
            r#"{"generation":-1}"#,
            r#"{"generation":18446744073709551616}"#,
            r#"{"generation":1,"limits":{"head":4}}"#,
        ] {
            assert!(
                serde_json::from_str::<RetentionCatchUpRequest>(text).is_err(),
                "{text}"
            );
        }
        let mut request = RetentionCatchUpRequest {
            generation: 0,
            limits: Default::default(),
        };
        assert!(request.validate().is_err());
        request.generation = 1;
        request.limits.maximum_tail_commits = 65;
        assert!(request.validate().is_err());
        request.limits = RetentionSwitchLimits {
            maximum_candidates: 0,
            ..Default::default()
        };
        assert!(request.validate().is_err());
    }

    #[test]
    fn complete_response_all_u64_states_fit_fixed_cap() {
        for state in [
            RetentionLifecycleState::Ready,
            RetentionLifecycleState::Active,
            RetentionLifecycleState::Retired,
        ] {
            let response = RetentionCatchUpResponse {
                generation: u64::MAX,
                state,
                base_seq: u64::MAX,
                catalog_revision: u64::MAX,
                observed_head: u64::MAX,
                full_artifact: true,
                checked_artifacts: u64::MAX,
                checked_dependencies: u64::MAX,
                checked_pages: u64::MAX,
                checked_bytes: u64::MAX,
                examined_commits: u64::MAX,
                applied_commits: u64::MAX,
                applied_mutations: u64::MAX,
                examined_candidates: u64::MAX,
                logical_io_bytes: u64::MAX,
                device_read_bytes: u64::MAX,
                device_write_bytes: u64::MAX,
                device_metadata_operations: u64::MAX,
            };
            let wire = serde_json::to_vec(&response).unwrap();
            assert!(wire.len() < MAX_RETENTION_CATCH_UP_RESPONSE_BYTES);
            assert_eq!(
                serde_json::from_slice::<RetentionCatchUpResponse>(&wire).unwrap(),
                response
            );
            let session = crate::RetentionCatchUpSessionResponse {
                session: crate::RetentionCatchUpSessionId::from_bytes([255; 16]),
                observation: response,
            };
            let wire = serde_json::to_vec(&session).unwrap();
            assert!(wire.len() < MAX_RETENTION_CATCH_UP_RESPONSE_BYTES);
            assert_eq!(
                serde_json::from_slice::<crate::RetentionCatchUpSessionResponse>(&wire).unwrap(),
                session
            );
        }
    }
}
