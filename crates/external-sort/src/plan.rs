use cognivium_common::{Digest, Result};
use serde::{Deserialize, Serialize};

use crate::{invalid, limit};

const MIN_RUN_MEMORY_BYTES: usize = 64 * 1024;
const MAX_RUN_MEMORY_BYTES: usize = 1024 * 1024 * 1024;
const MIN_IO_BUFFER_BYTES: usize = 4 * 1024;
const MAX_IO_BUFFER_BYTES: usize = 8 * 1024 * 1024;
const RECORD_OWNER_ENVELOPE_BYTES: u64 = 96;
pub(crate) const RUN_HEADER_BYTES: u64 = 80;
pub(crate) const RUN_FOOTER_BYTES: u64 = 128;
pub(crate) const RECORD_PREFIX_CRC_BYTES: u64 = 12;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DuplicatePolicy {
    Reject,
    Identical,
    KeepFirst,
    KeepLast,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct SourceShape {
    pub records: u64,
    pub key_bytes: u64,
    pub value_bytes: u64,
    pub maximum_key_bytes: u32,
    pub maximum_value_bytes: u32,
}

impl SourceShape {
    pub fn validate(self) -> Result<Self> {
        if self.records == 0 {
            if self.key_bytes != 0
                || self.value_bytes != 0
                || self.maximum_key_bytes != 0
                || self.maximum_value_bytes != 0
            {
                return Err(invalid("empty source shape contains record bytes"));
            }
            return Ok(self);
        }
        if self.maximum_key_bytes == 0
            || u64::from(self.maximum_key_bytes) > self.key_bytes
            || u64::from(self.maximum_value_bytes) > self.value_bytes
            || self.key_bytes < self.records
        {
            return Err(invalid("source shape maxima or totals are inconsistent"));
        }
        Ok(self)
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct SortPolicy {
    pub run_memory_bytes: usize,
    pub maximum_records_per_run: u32,
    pub fan_in: u16,
    pub maximum_initial_runs: u32,
    pub maximum_merge_passes: u16,
    pub io_buffer_bytes: usize,
    pub output_batch_rows: u16,
    pub duplicate_policy: DuplicatePolicy,
}

impl Default for SortPolicy {
    fn default() -> Self {
        Self {
            run_memory_bytes: 8 * 1024 * 1024,
            maximum_records_per_run: 65_536,
            fan_in: 16,
            maximum_initial_runs: 16_384,
            maximum_merge_passes: 16,
            io_buffer_bytes: 256 * 1024,
            output_batch_rows: 256,
            duplicate_policy: DuplicatePolicy::Identical,
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct SortPlan {
    pub format_major: u16,
    pub format_minor: u16,
    pub shape: SourceShape,
    pub policy: SortPolicy,
    pub record_encoded_bytes: u64,
    pub initial_runs: u32,
    pub merge_passes: u16,
    pub maximum_live_files: u32,
    pub maximum_scratch_bytes: u64,
    pub maximum_final_bytes: u64,
    pub namespace_objects: u32,
}

impl SortPlan {
    pub fn build(shape: SourceShape, policy: SortPolicy) -> Result<Self> {
        let shape = shape.validate()?;
        validate_policy(policy)?;
        let maximum_record_memory = u64::from(shape.maximum_key_bytes)
            .checked_add(u64::from(shape.maximum_value_bytes))
            .and_then(|bytes| bytes.checked_add(RECORD_OWNER_ENVELOPE_BYTES))
            .ok_or_else(|| limit("maximum record memory overflows"))?;
        if shape.records != 0 && maximum_record_memory > policy.run_memory_bytes as u64 {
            return Err(limit("one record cannot fit the run memory limit"));
        }
        let memory_records = if shape.records == 0 {
            1
        } else {
            (policy.run_memory_bytes as u64 / maximum_record_memory).max(1)
        };
        let records_per_run = memory_records.min(u64::from(policy.maximum_records_per_run));
        let initial_runs_u64 = ceil_div(shape.records, records_per_run)?;
        let initial_runs = u32::try_from(initial_runs_u64)
            .map_err(|_| limit("initial run count exceeds address space"))?;
        if initial_runs > policy.maximum_initial_runs {
            return Err(limit("initial run count exceeds policy"));
        }
        let merge_passes = merge_passes(initial_runs_u64, u64::from(policy.fan_in))?;
        if merge_passes > policy.maximum_merge_passes {
            return Err(limit("merge pass count exceeds policy"));
        }
        let record_encoded_bytes = shape
            .key_bytes
            .checked_add(shape.value_bytes)
            .and_then(|bytes| {
                RECORD_PREFIX_CRC_BYTES
                    .checked_mul(shape.records)
                    .and_then(|overhead| bytes.checked_add(overhead))
            })
            .ok_or_else(|| limit("encoded record bytes overflow"))?;
        let initial_file_bytes = run_bytes(record_encoded_bytes, initial_runs_u64)?;
        let next_runs = ceil_div(initial_runs_u64, u64::from(policy.fan_in))?;
        let next_file_bytes = run_bytes(record_encoded_bytes, next_runs)?;
        let maximum_scratch_bytes = initial_file_bytes
            .checked_add(next_file_bytes)
            .ok_or_else(|| limit("scratch byte plan overflows"))?;
        let maximum_live_files_u64 = initial_runs_u64
            .checked_add(next_runs)
            .ok_or_else(|| limit("live file plan overflows"))?;
        let maximum_live_files = u32::try_from(maximum_live_files_u64)
            .map_err(|_| limit("live file count exceeds address space"))?;
        let namespace_objects = maximum_live_files
            .checked_add(1)
            .ok_or_else(|| limit("namespace object plan overflows"))?;
        Ok(Self {
            format_major: 1,
            format_minor: 0,
            shape,
            policy,
            record_encoded_bytes,
            initial_runs,
            merge_passes,
            maximum_live_files,
            maximum_scratch_bytes,
            maximum_final_bytes: run_bytes(record_encoded_bytes, u64::from(initial_runs != 0))?,
            namespace_objects,
        })
    }

    pub fn validate(self) -> Result<Self> {
        let rebuilt = Self::build(self.shape, self.policy)?;
        if self != rebuilt {
            return Err(invalid(
                "sort plan does not reproduce from its source and policy",
            ));
        }
        Ok(self)
    }

    pub fn digest(self) -> Result<Digest> {
        Ok(Digest::from_blake3_bytes(self.digest_bytes()?))
    }

    pub(crate) fn digest_bytes(self) -> Result<[u8; 32]> {
        let bytes = serde_json::to_vec(&self.validate()?)
            .map_err(|error| invalid(format!("sort plan encoding failed: {error}")))?;
        Ok(*blake3::hash(&bytes).as_bytes())
    }
}

fn validate_policy(policy: SortPolicy) -> Result<()> {
    if !(MIN_RUN_MEMORY_BYTES..=MAX_RUN_MEMORY_BYTES).contains(&policy.run_memory_bytes)
        || policy.maximum_records_per_run == 0
        || !(2..=64).contains(&policy.fan_in)
        || policy.maximum_initial_runs == 0
        || policy.maximum_merge_passes == 0
        || !(MIN_IO_BUFFER_BYTES..=MAX_IO_BUFFER_BYTES).contains(&policy.io_buffer_bytes)
        || !policy.io_buffer_bytes.is_power_of_two()
        || policy.output_batch_rows == 0
        || policy.output_batch_rows > 256
    {
        return Err(invalid("external sort policy is outside bounded limits"));
    }
    Ok(())
}

fn run_bytes(records: u64, runs: u64) -> Result<u64> {
    RUN_HEADER_BYTES
        .checked_add(RUN_FOOTER_BYTES)
        .and_then(|overhead| overhead.checked_mul(runs))
        .and_then(|overhead| records.checked_add(overhead))
        .ok_or_else(|| limit("run byte plan overflows"))
}

fn ceil_div(value: u64, divisor: u64) -> Result<u64> {
    if divisor == 0 {
        return Err(invalid("external sort divisor is zero"));
    }
    value
        .checked_add(divisor - 1)
        .map(|adjusted| adjusted / divisor)
        .ok_or_else(|| limit("external sort ceiling division overflows"))
}

fn merge_passes(mut runs: u64, fan_in: u64) -> Result<u16> {
    let mut passes = 0_u16;
    while runs > 1 {
        runs = ceil_div(runs, fan_in)?;
        passes = passes
            .checked_add(1)
            .ok_or_else(|| limit("merge pass counter overflows"))?;
    }
    Ok(passes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_is_reproducible_checked_and_architecture_stable() {
        let shape = SourceShape {
            records: 100_000,
            key_bytes: 3_200_000,
            value_bytes: 12_800_000,
            maximum_key_bytes: 32,
            maximum_value_bytes: 128,
        };
        let plan = SortPlan::build(shape, SortPolicy::default()).unwrap();
        assert_eq!(plan.validate().unwrap(), plan);
        assert!(plan.initial_runs > 1);
        assert!(plan.merge_passes > 0);
        assert_eq!(plan.digest().unwrap(), plan.digest().unwrap());
        assert!(plan.maximum_scratch_bytes >= plan.maximum_final_bytes);
    }

    #[test]
    fn empty_shape_and_every_policy_boundary_fail_closed() {
        let empty = SortPlan::build(
            SourceShape {
                records: 0,
                key_bytes: 0,
                value_bytes: 0,
                maximum_key_bytes: 0,
                maximum_value_bytes: 0,
            },
            SortPolicy::default(),
        )
        .unwrap();
        assert_eq!(empty.initial_runs, 0);
        assert_eq!(empty.maximum_final_bytes, 0);

        let shape = SourceShape {
            records: 1,
            key_bytes: 1,
            value_bytes: 100_000,
            maximum_key_bytes: 1,
            maximum_value_bytes: 100_000,
        };
        let policy = SortPolicy {
            run_memory_bytes: 64 * 1024,
            ..SortPolicy::default()
        };
        assert!(SortPlan::build(shape, policy).is_err());
        for fan_in in [0, 1, 65, u16::MAX] {
            let policy = SortPolicy {
                fan_in,
                ..SortPolicy::default()
            };
            assert!(SortPlan::build(shape, policy).is_err());
        }
    }

    #[test]
    fn source_totals_limits_and_forged_plan_are_rejected() {
        let invalid_shape = SourceShape {
            records: 2,
            key_bytes: 1,
            value_bytes: 0,
            maximum_key_bytes: 1,
            maximum_value_bytes: 0,
        };
        assert!(SortPlan::build(invalid_shape, SortPolicy::default()).is_err());

        let shape = SourceShape {
            records: 1_000_000,
            key_bytes: 32_000_000,
            value_bytes: 128_000_000,
            maximum_key_bytes: 32,
            maximum_value_bytes: 128,
        };
        let policy = SortPolicy {
            maximum_initial_runs: 1,
            ..SortPolicy::default()
        };
        assert!(SortPlan::build(shape, policy).is_err());
        let mut plan = SortPlan::build(shape, SortPolicy::default()).unwrap();
        plan.maximum_scratch_bytes -= 1;
        assert!(plan.validate().is_err());
    }
}
