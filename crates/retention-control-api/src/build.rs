//! Bounded, provider-neutral build command. No client-supplied durable identity.
use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct RetentionBuildRequest {
    pub deadline_ms: u64,
    pub maximum_workspace_bytes: u64,
    pub maximum_external_scratch_bytes: u64,
    pub maximum_combined_device_bytes: u64,
    pub maximum_operation_memory_bytes: u64,
    pub maximum_candidates: u64,
    pub maximum_logical_io_bytes: u64,
    pub maximum_device_io_bytes: u64,
    pub maximum_metadata_operations: u64,
}

impl Default for RetentionBuildRequest {
    fn default() -> Self {
        const GIB: u64 = 1024 * 1024 * 1024;
        Self {
            deadline_ms: 3_600_000,
            maximum_workspace_bytes: 64 * GIB,
            maximum_external_scratch_bytes: 64 * GIB,
            maximum_combined_device_bytes: 128 * GIB,
            maximum_operation_memory_bytes: GIB / 2,
            maximum_candidates: 10_000_000,
            maximum_logical_io_bytes: 128 * GIB,
            maximum_device_io_bytes: 256 * GIB,
            maximum_metadata_operations: 1_000_000,
        }
    }
}

impl RetentionBuildRequest {
    pub fn validate(self) -> Result<()> {
        if !(1..=7 * 24 * 60 * 60 * 1000).contains(&self.deadline_ms)
            || self.maximum_workspace_bytes == 0
            || self.maximum_combined_device_bytes == 0
            || self.maximum_operation_memory_bytes == 0
            || self.maximum_candidates == 0
            || self.maximum_logical_io_bytes == 0
            || self.maximum_device_io_bytes == 0
            || self.maximum_metadata_operations == 0
        {
            return Err(StableError::new(
                "RETENTION_BUILD_REQUEST",
                "retention build limits are invalid",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_explicit_zero_external_scratch_are_finite_and_valid() {
        let default: RetentionBuildRequest = serde_json::from_str("{}").unwrap();
        assert_eq!(default, RetentionBuildRequest::default());
        default.validate().unwrap();
        RetentionBuildRequest {
            maximum_external_scratch_bytes: 0,
            ..default
        }
        .validate()
        .unwrap();
        assert_eq!(
            serde_json::from_str::<RetentionBuildRequest>(
                &serde_json::to_string(&default).unwrap()
            )
            .unwrap(),
            default
        );
    }

    #[test]
    fn identity_unknown_duplicate_negative_fraction_and_overflow_are_rejected() {
        for json in [
            r#"{"head":1}"#,
            r#"{"provider":"x"}"#,
            r#"{"generation":1}"#,
            r#"{"maximum_candidates":1,"maximum_candidates":2}"#,
            r#"{"maximum_candidates":-1}"#,
            r#"{"maximum_candidates":1.5}"#,
            r#"{"maximum_candidates":18446744073709551616}"#,
        ] {
            assert!(
                serde_json::from_str::<RetentionBuildRequest>(json).is_err(),
                "{json}"
            );
        }
    }

    #[test]
    fn every_required_nonzero_limit_and_deadline_boundary_is_checked() {
        let fields = [
            "deadline_ms",
            "maximum_workspace_bytes",
            "maximum_combined_device_bytes",
            "maximum_operation_memory_bytes",
            "maximum_candidates",
            "maximum_logical_io_bytes",
            "maximum_device_io_bytes",
            "maximum_metadata_operations",
        ];
        for field in fields {
            let request: RetentionBuildRequest =
                serde_json::from_str(&format!(r#"{{"{field}":0}}"#)).unwrap();
            assert!(request.validate().is_err(), "{field}");
        }
        for value in [1, 7 * 24 * 60 * 60 * 1000] {
            RetentionBuildRequest {
                deadline_ms: value,
                ..Default::default()
            }
            .validate()
            .unwrap();
        }
        assert!(
            RetentionBuildRequest {
                deadline_ms: 7 * 24 * 60 * 60 * 1000 + 1,
                ..Default::default()
            }
            .validate()
            .is_err()
        );
    }
}
