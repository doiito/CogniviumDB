//! Explicit CAS and bounded preparation for native generation switches.
use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

pub const MAX_RETENTION_SWITCH_TAIL_COMMITS: usize = 64;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionSwitchRequest {
    pub generation: u64,
    /// Required on the wire: null explicitly requests the first activation.
    #[serde(deserialize_with = "required_optional_generation")]
    pub expected_active: Option<u64>,
    #[serde(default = "default_limits")]
    pub limits: RetentionSwitchLimits,
}

fn default_limits() -> RetentionSwitchLimits {
    RetentionSwitchLimits::default()
}

pub(super) fn required_optional_generation<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<Option<u64>, D::Error> {
    Option::<u64>::deserialize(deserializer)
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionSwitchLimits {
    pub deadline_ms: u64,
    pub maximum_candidates: u64,
    pub maximum_logical_io_bytes: u64,
    pub maximum_device_io_bytes: u64,
    pub maximum_metadata_operations: u64,
    pub maximum_tail_commits: usize,
}

impl Default for RetentionSwitchLimits {
    fn default() -> Self {
        Self {
            deadline_ms: 30_000,
            maximum_candidates: 10_000_000,
            maximum_logical_io_bytes: 128 * 1024 * 1024 * 1024,
            maximum_device_io_bytes: 256 * 1024 * 1024 * 1024,
            maximum_metadata_operations: 1_000_000,
            maximum_tail_commits: MAX_RETENTION_SWITCH_TAIL_COMMITS,
        }
    }
}

impl RetentionSwitchRequest {
    pub fn validate(self, rollback: bool) -> Result<()> {
        if self.generation == 0
            || self.expected_active == Some(0)
            || self.expected_active == Some(self.generation)
            || (rollback && self.expected_active.is_none())
            || !(1..=7 * 24 * 60 * 60 * 1000).contains(&self.limits.deadline_ms)
            || self.limits.maximum_candidates == 0
            || self.limits.maximum_logical_io_bytes == 0
            || self.limits.maximum_device_io_bytes == 0
            || self.limits.maximum_metadata_operations == 0
            || !(1..=MAX_RETENTION_SWITCH_TAIL_COMMITS).contains(&self.limits.maximum_tail_commits)
        {
            return Err(StableError::new(
                "RETENTION_SWITCH_REQUEST",
                "retention switch identity or limits are invalid",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn explicit_null_or_generation_cas_roundtrips_without_loss() {
        for json in [
            r#"{"generation":1,"expected_active":null}"#,
            r#"{"generation":18446744073709551615,"expected_active":18446744073709551614}"#,
        ] {
            let request: RetentionSwitchRequest = serde_json::from_str(json).unwrap();
            request.validate(false).unwrap();
            assert_eq!(
                serde_json::from_str::<RetentionSwitchRequest>(
                    &serde_json::to_string(&request).unwrap()
                )
                .unwrap(),
                request
            );
        }
    }
    #[test]
    fn missing_cas_unknown_duplicate_and_invalid_integer_fields_are_rejected() {
        for json in [
            r#"{"generation":1}"#,
            r#"{"generation":1,"expected_active":null,"head":1}"#,
            r#"{"generation":1,"expected_active":null,"expected_active":2}"#,
            r#"{"generation":1,"expected_active":-1}"#,
            r#"{"generation":1,"expected_active":1.5}"#,
            r#"{"generation":1,"expected_active":18446744073709551616}"#,
            r#"{"generation":1,"expected_active":null,"limits":{"manifest":"x"}}"#,
        ] {
            assert!(
                serde_json::from_str::<RetentionSwitchRequest>(json).is_err(),
                "{json}"
            );
        }
    }
    #[test]
    fn zero_limits_tail_hard_cap_same_generation_and_rollback_without_active_refuse() {
        let request: RetentionSwitchRequest =
            serde_json::from_str(r#"{"generation":1,"expected_active":null}"#).unwrap();
        assert!(request.validate(true).is_err());
        for limits in [
            RetentionSwitchLimits {
                maximum_tail_commits: 65,
                ..request.limits
            },
            RetentionSwitchLimits {
                maximum_candidates: 0,
                ..request.limits
            },
            RetentionSwitchLimits {
                deadline_ms: 0,
                ..request.limits
            },
        ] {
            assert!(
                RetentionSwitchRequest { limits, ..request }
                    .validate(false)
                    .is_err()
            );
        }
        assert!(
            RetentionSwitchRequest {
                expected_active: Some(1),
                ..request
            }
            .validate(false)
            .is_err()
        );
    }
}
