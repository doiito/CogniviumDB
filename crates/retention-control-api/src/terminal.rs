//! Explicit, atomic terminal sets; physical compensation is reported separately.
use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

use crate::{RetentionInspectionLimits, RetentionLifecycleState};

pub const MAX_RETENTION_TERMINAL_GENERATIONS: usize = 256;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionReclaimRequest {
    pub generations: Vec<u64>,
    pub expected_catalog_revision: u64,
    #[serde(default = "minimum_age")]
    pub minimum_retired_commits: u64,
    #[serde(default)]
    pub limits: RetentionInspectionLimits,
}

const fn minimum_age() -> u64 {
    1
}

impl RetentionReclaimRequest {
    pub fn validate(&self) -> Result<()> {
        validate_set(&self.generations, self.expected_catalog_revision)?;
        if self.minimum_retired_commits == 0 {
            return Err(invalid());
        }
        self.limits.validate()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionDiscardFailedRequest {
    pub generations: Vec<u64>,
    pub expected_catalog_revision: u64,
    #[serde(default)]
    pub limits: RetentionInspectionLimits,
}

impl RetentionDiscardFailedRequest {
    pub fn validate(&self) -> Result<()> {
        validate_set(&self.generations, self.expected_catalog_revision)?;
        self.limits.validate()
    }
}

fn validate_set(generations: &[u64], revision: u64) -> Result<()> {
    if revision == 0
        || generations.is_empty()
        || generations.len() > MAX_RETENTION_TERMINAL_GENERATIONS
        || generations[0] == 0
        || generations.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(invalid());
    }
    Ok(())
}

fn invalid() -> StableError {
    StableError::new(
        "RETENTION_TERMINAL_INPUT",
        "terminal transition requires a nonempty ordered unique set, revision and grace",
    )
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetentionTerminalKind {
    ReclaimRetired,
    DiscardFailed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RetentionTerminalResponse {
    pub operation: RetentionTerminalKind,
    pub generations: Vec<u64>,
    pub state: RetentionLifecycleState,
    pub commit_seq: u64,
    pub trace_id: String,
    pub idempotent_replay: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn terminal_requests_bound_canonical_sets_revision_grace_and_unknown_fields() {
        let mut request = RetentionReclaimRequest {
            generations: (1..=256).collect(),
            expected_catalog_revision: u64::MAX,
            minimum_retired_commits: u64::MAX,
            limits: Default::default(),
        };
        request.validate().unwrap();
        for values in [vec![], vec![0], vec![2, 1], vec![1, 1], (1..=257).collect()] {
            request.generations = values;
            assert!(request.validate().is_err());
        }
        request.generations = vec![u64::MAX];
        request.validate().unwrap();
        request.expected_catalog_revision = 0;
        assert!(request.validate().is_err());
        request.expected_catalog_revision = 1;
        request.minimum_retired_commits = 0;
        assert!(request.validate().is_err());
        for text in [
            r#"{"generations":[1],"expected_catalog_revision":1,"path":"x"}"#,
            r#"{"generations":[1],"expected_catalog_revision":1,"limits":{"future":1}}"#,
        ] {
            assert!(serde_json::from_str::<RetentionReclaimRequest>(text).is_err());
            assert!(serde_json::from_str::<RetentionDiscardFailedRequest>(text).is_err());
        }
    }

    #[test]
    fn terminal_requests_have_exact_u64_roundtrips_and_distinct_kinds() {
        let reclaim: RetentionReclaimRequest = serde_json::from_str(r#"{"generations":[18446744073709551615],"expected_catalog_revision":18446744073709551615}"#).unwrap();
        assert_eq!(reclaim.minimum_retired_commits, 1);
        reclaim.validate().unwrap();
        assert_eq!(
            serde_json::from_slice::<RetentionReclaimRequest>(
                &serde_json::to_vec(&reclaim).unwrap()
            )
            .unwrap(),
            reclaim
        );
        let discard = RetentionDiscardFailedRequest {
            generations: reclaim.generations,
            expected_catalog_revision: reclaim.expected_catalog_revision,
            limits: reclaim.limits,
        };
        discard.validate().unwrap();
        assert_eq!(
            serde_json::from_slice::<RetentionDiscardFailedRequest>(
                &serde_json::to_vec(&discard).unwrap()
            )
            .unwrap(),
            discard
        );
        for operation in [
            RetentionTerminalKind::ReclaimRetired,
            RetentionTerminalKind::DiscardFailed,
        ] {
            let value = RetentionTerminalResponse {
                operation,
                generations: vec![u64::MAX],
                state: RetentionLifecycleState::Reclaimed,
                commit_seq: u64::MAX,
                trace_id: "original".into(),
                idempotent_replay: true,
            };
            assert_eq!(
                serde_json::from_slice::<RetentionTerminalResponse>(
                    &serde_json::to_vec(&value).unwrap()
                )
                .unwrap(),
                value
            );
        }
    }
}
