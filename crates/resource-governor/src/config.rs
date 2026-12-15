use cognivium_common::{Result, StableError};
use serde::{Deserialize, Serialize};

const MAX_DEVICE_LABEL_BYTES: usize = 128;
const MAX_INFLIGHT_OPERATIONS: usize = 1_024;
const MAX_QUEUED_OPERATIONS: usize = 1_000_000;
const MAX_WAIT_MILLIS: u64 = 60 * 60 * 1_000;
const MAX_DEADLINE_SLACK_MILLIS: u64 = 60_000;
const MAX_WEIGHT_SUM: u32 = 4_096;

pub const DEFAULT_IO_DEADLINE_SLACK_MILLIS: u64 = 5;
pub const DEFAULT_QUERY_RESULT_MEMORY_HARD_BYTES: usize = 256 * 1024 * 1024;
pub const DEFAULT_QUERY_WIRE_MEMORY_HARD_BYTES: usize = 256 * 1024 * 1024;
pub const DEFAULT_ORDERED_IDENTITY_MEMORY_HARD_BYTES: usize = 256 * 1024 * 1024;
pub const DEFAULT_MEMORY_CONSOLIDATION_MEMORY_HARD_BYTES: usize = 512 * 1024 * 1024;

const fn default_deadline_slack_millis() -> u64 {
    DEFAULT_IO_DEADLINE_SLACK_MILLIS
}

const fn default_query_result_memory_hard_bytes() -> usize {
    DEFAULT_QUERY_RESULT_MEMORY_HARD_BYTES
}

const fn default_query_wire_memory_hard_bytes() -> usize {
    DEFAULT_QUERY_WIRE_MEMORY_HARD_BYTES
}

const fn default_ordered_identity_memory_hard_bytes() -> usize {
    DEFAULT_ORDERED_IDENTITY_MEMORY_HARD_BYTES
}

const fn default_memory_consolidation_memory_hard_bytes() -> usize {
    DEFAULT_MEMORY_CONSOLIDATION_MEMORY_HARD_BYTES
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct IoWeights {
    pub commit_recovery: u16,
    pub interactive: u16,
    pub maintenance: u16,
    pub bulk: u16,
}

impl Default for IoWeights {
    fn default() -> Self {
        Self {
            commit_recovery: 8,
            interactive: 4,
            maintenance: 2,
            bulk: 1,
        }
    }
}

impl IoWeights {
    pub(crate) fn values(self) -> [u16; 4] {
        [
            self.commit_recovery,
            self.interactive,
            self.maintenance,
            self.bulk,
        ]
    }

    pub(crate) fn total(self) -> usize {
        self.values().into_iter().map(usize::from).sum()
    }

    fn validate(self) -> Result<()> {
        let values = self.values();
        let total = values
            .into_iter()
            .try_fold(0u32, |sum, weight| sum.checked_add(u32::from(weight)))
            .ok_or_else(invalid)?;
        if values.contains(&0) || total > MAX_WEIGHT_SUM {
            return Err(invalid());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct IoGovernorConfig {
    pub device_label: String,
    pub max_inflight_operations: usize,
    pub max_inflight_bytes: u64,
    pub max_request_bytes: u64,
    pub max_queued_operations: usize,
    /// Absolute admission timeout from acquire_default entry, not merely the
    /// time spent registered in the queue and not the syscall service time.
    pub default_wait_millis: u64,
    #[serde(default = "default_deadline_slack_millis")]
    pub deadline_slack_millis: u64,
    pub weights: IoWeights,
}

impl Default for IoGovernorConfig {
    fn default() -> Self {
        Self {
            device_label: "database-root".into(),
            max_inflight_operations: 4,
            max_inflight_bytes: 4 * 1024 * 1024,
            max_request_bytes: 1024 * 1024,
            max_queued_operations: 4_096,
            default_wait_millis: 30_000,
            deadline_slack_millis: DEFAULT_IO_DEADLINE_SLACK_MILLIS,
            weights: IoWeights::default(),
        }
    }
}

impl IoGovernorConfig {
    pub fn validate(&self) -> Result<()> {
        let capacity_for_every_slot = u64::try_from(self.max_inflight_operations)
            .ok()
            .and_then(|operations| self.max_request_bytes.checked_mul(operations));
        if self.device_label.is_empty()
            || self.device_label.len() > MAX_DEVICE_LABEL_BYTES
            || self.device_label.chars().any(char::is_control)
            || self.max_inflight_operations == 0
            || self.max_inflight_operations > MAX_INFLIGHT_OPERATIONS
            || self.max_inflight_bytes == 0
            || self.max_request_bytes == 0
            || self.max_request_bytes > self.max_inflight_bytes
            || capacity_for_every_slot.is_none_or(|bytes| bytes > self.max_inflight_bytes)
            || self.max_queued_operations == 0
            || self.max_queued_operations > MAX_QUEUED_OPERATIONS
            || self.default_wait_millis == 0
            || self.default_wait_millis > MAX_WAIT_MILLIS
            || self.deadline_slack_millis > MAX_DEADLINE_SLACK_MILLIS
        {
            return Err(invalid());
        }
        self.weights.validate()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ResourceGovernorConfig {
    pub retained_memory_hard_bytes: usize,
    #[serde(default = "default_query_result_memory_hard_bytes")]
    pub query_result_memory_hard_bytes: usize,
    #[serde(default = "default_query_wire_memory_hard_bytes")]
    pub query_wire_memory_hard_bytes: usize,
    #[serde(default = "default_ordered_identity_memory_hard_bytes")]
    pub ordered_identity_memory_hard_bytes: usize,
    #[serde(default = "default_memory_consolidation_memory_hard_bytes")]
    pub memory_consolidation_memory_hard_bytes: usize,
    pub page_codec_session_hard_bytes: usize,
    pub index_artifact_load_hard_bytes: usize,
    pub index_provider_memory_hard_bytes: usize,
    pub paged_vector_query_memory_hard_bytes: usize,
    pub paged_fulltext_query_memory_hard_bytes: usize,
    pub io: IoGovernorConfig,
}

impl Default for ResourceGovernorConfig {
    fn default() -> Self {
        Self {
            retained_memory_hard_bytes: 4 * 1024 * 1024 * 1024,
            query_result_memory_hard_bytes: DEFAULT_QUERY_RESULT_MEMORY_HARD_BYTES,
            query_wire_memory_hard_bytes: DEFAULT_QUERY_WIRE_MEMORY_HARD_BYTES,
            ordered_identity_memory_hard_bytes: DEFAULT_ORDERED_IDENTITY_MEMORY_HARD_BYTES,
            memory_consolidation_memory_hard_bytes: DEFAULT_MEMORY_CONSOLIDATION_MEMORY_HARD_BYTES,
            page_codec_session_hard_bytes: 512 * 1024 * 1024,
            index_artifact_load_hard_bytes: 1024 * 1024 * 1024 + 8 * 1024 * 1024,
            index_provider_memory_hard_bytes: 2 * 1024 * 1024 * 1024,
            paged_vector_query_memory_hard_bytes: 256 * 1024 * 1024,
            paged_fulltext_query_memory_hard_bytes: 256 * 1024 * 1024,
            io: IoGovernorConfig::default(),
        }
    }
}

impl ResourceGovernorConfig {
    pub fn validate(&self) -> Result<()> {
        if self.retained_memory_hard_bytes == 0
            || self.retained_memory_hard_bytes > isize::MAX as usize
            || self.query_result_memory_hard_bytes == 0
            || self.query_result_memory_hard_bytes > self.retained_memory_hard_bytes
            || self.query_wire_memory_hard_bytes == 0
            || self.query_wire_memory_hard_bytes > self.retained_memory_hard_bytes
            || self.ordered_identity_memory_hard_bytes == 0
            || self.ordered_identity_memory_hard_bytes > self.retained_memory_hard_bytes
            || self.memory_consolidation_memory_hard_bytes == 0
            || self.memory_consolidation_memory_hard_bytes > self.retained_memory_hard_bytes
            || self.page_codec_session_hard_bytes == 0
            || self.page_codec_session_hard_bytes > self.retained_memory_hard_bytes
            || self.index_artifact_load_hard_bytes == 0
            || self.index_artifact_load_hard_bytes > self.retained_memory_hard_bytes
            || self.index_provider_memory_hard_bytes == 0
            || self.index_provider_memory_hard_bytes > self.retained_memory_hard_bytes
            || self.paged_vector_query_memory_hard_bytes == 0
            || self.paged_vector_query_memory_hard_bytes > self.retained_memory_hard_bytes
            || self.paged_fulltext_query_memory_hard_bytes == 0
            || self.paged_fulltext_query_memory_hard_bytes > self.retained_memory_hard_bytes
        {
            return Err(invalid());
        }
        self.io.validate()
    }

    pub fn validate_child_memory_limit(&self, hard_bytes: usize) -> Result<()> {
        if hard_bytes == 0 || hard_bytes > self.retained_memory_hard_bytes {
            return Err(StableError::new(
                "RESOURCE_GOVERNOR_CONFIG",
                "memory pool hard limit must fit the process retained-memory limit",
            ));
        }
        Ok(())
    }
}

fn invalid() -> StableError {
    StableError::new(
        "INVALID_RESOURCE_GOVERNOR_CONFIG",
        "resource governor memory, device, queue, request, wait or weight limits are invalid",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_hard_boundary_is_validated() {
        let valid = ResourceGovernorConfig::default();
        valid.validate().unwrap();
        let mut cases = Vec::new();
        let mut config = valid.clone();
        config.retained_memory_hard_bytes = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.query_result_memory_hard_bytes = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.query_result_memory_hard_bytes = config.retained_memory_hard_bytes + 1;
        cases.push(config);
        let mut config = valid.clone();
        config.query_wire_memory_hard_bytes = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.query_wire_memory_hard_bytes = config.retained_memory_hard_bytes + 1;
        cases.push(config);
        let mut config = valid.clone();
        config.ordered_identity_memory_hard_bytes = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.ordered_identity_memory_hard_bytes = config.retained_memory_hard_bytes + 1;
        cases.push(config);
        let mut config = valid.clone();
        config.memory_consolidation_memory_hard_bytes = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.memory_consolidation_memory_hard_bytes = config.retained_memory_hard_bytes + 1;
        cases.push(config);
        let mut config = valid.clone();
        config.page_codec_session_hard_bytes = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.page_codec_session_hard_bytes = config.retained_memory_hard_bytes + 1;
        cases.push(config);
        let mut config = valid.clone();
        config.index_artifact_load_hard_bytes = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.index_artifact_load_hard_bytes = config.retained_memory_hard_bytes + 1;
        cases.push(config);
        let mut config = valid.clone();
        config.index_provider_memory_hard_bytes = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.index_provider_memory_hard_bytes = config.retained_memory_hard_bytes + 1;
        cases.push(config);
        let mut config = valid.clone();
        config.paged_vector_query_memory_hard_bytes = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.paged_vector_query_memory_hard_bytes = config.retained_memory_hard_bytes + 1;
        cases.push(config);
        let mut config = valid.clone();
        config.paged_fulltext_query_memory_hard_bytes = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.paged_fulltext_query_memory_hard_bytes = config.retained_memory_hard_bytes + 1;
        cases.push(config);
        let mut config = valid.clone();
        config.io.device_label.clear();
        cases.push(config);
        let mut config = valid.clone();
        config.io.max_inflight_operations = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.io.max_inflight_bytes = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.io.max_request_bytes = config.io.max_inflight_bytes + 1;
        cases.push(config);
        let mut config = valid.clone();
        config.io.max_inflight_bytes = config.io.max_request_bytes;
        cases.push(config);
        let mut config = valid.clone();
        config.io.max_queued_operations = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.io.default_wait_millis = 0;
        cases.push(config);
        let mut config = valid.clone();
        config.io.deadline_slack_millis = MAX_DEADLINE_SLACK_MILLIS + 1;
        cases.push(config);
        let mut config = valid;
        config.io.weights.bulk = 0;
        cases.push(config);
        for invalid in cases {
            assert_eq!(
                invalid.validate().unwrap_err().code,
                "INVALID_RESOURCE_GOVERNOR_CONFIG"
            );
        }
    }

    #[test]
    fn legacy_json_uses_the_versioned_deadline_slack_default() {
        let mut value = serde_json::to_value(IoGovernorConfig::default()).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .remove("deadline_slack_millis");
        let decoded: IoGovernorConfig = serde_json::from_value(value).unwrap();
        assert_eq!(
            decoded.deadline_slack_millis,
            DEFAULT_IO_DEADLINE_SLACK_MILLIS
        );
        decoded.validate().unwrap();
    }

    #[test]
    fn legacy_resource_json_uses_the_query_memory_defaults() {
        let mut value = serde_json::to_value(ResourceGovernorConfig::default()).unwrap();
        value
            .as_object_mut()
            .unwrap()
            .remove("query_result_memory_hard_bytes");
        value
            .as_object_mut()
            .unwrap()
            .remove("ordered_identity_memory_hard_bytes");
        value
            .as_object_mut()
            .unwrap()
            .remove("query_wire_memory_hard_bytes");
        value
            .as_object_mut()
            .unwrap()
            .remove("memory_consolidation_memory_hard_bytes");
        let decoded: ResourceGovernorConfig = serde_json::from_value(value).unwrap();
        assert_eq!(
            decoded.query_result_memory_hard_bytes,
            DEFAULT_QUERY_RESULT_MEMORY_HARD_BYTES
        );
        assert_eq!(
            decoded.ordered_identity_memory_hard_bytes,
            DEFAULT_ORDERED_IDENTITY_MEMORY_HARD_BYTES
        );
        assert_eq!(
            decoded.query_wire_memory_hard_bytes,
            DEFAULT_QUERY_WIRE_MEMORY_HARD_BYTES
        );
        assert_eq!(
            decoded.memory_consolidation_memory_hard_bytes,
            DEFAULT_MEMORY_CONSOLIDATION_MEMORY_HARD_BYTES
        );
        decoded.validate().unwrap();
    }
}
