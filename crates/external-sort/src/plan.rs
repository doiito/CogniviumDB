use cognivium_common::{Digest, Result};
use serde::{Deserialize, Serialize};

use crate::run_block::RUN_BLOCK_HEADER_BYTES;
use crate::{RunCompression, invalid, limit};

const MIN_RUN_MEMORY_BYTES: usize = 64 * 1024;
const MAX_RUN_MEMORY_BYTES: usize = 1024 * 1024 * 1024;
const MIN_IO_BUFFER_BYTES: usize = 4 * 1024;
const MAX_IO_BUFFER_BYTES: usize = 8 * 1024 * 1024;
const MIN_RUN_BLOCK_BYTES: u32 = 16 * 1024;
const MAX_RUN_BLOCK_BYTES: u32 = 1024 * 1024;
pub(crate) const RECORD_OWNER_ENVELOPE_BYTES: u64 = 256;
const MERGE_SOURCE_ENVELOPE_BYTES: u64 = 256;
const RUN_META_ENVELOPE_BYTES: u64 = 512;
const OPERATION_FIXED_ENVELOPE_BYTES: u64 =
    4 * 1024 + cognivium_resource_governor::directory_cleanup::FLAT_CLEANUP_MEMORY_BYTES as u64;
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

#[derive(Debug, Default, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ScratchRunDurability {
    /// Every completed run is synchronized before it can replace merge inputs.
    #[default]
    Durable,
    /// Runs are verified process-local scratch and are rebuilt after restart.
    Recomputable,
}

impl ScratchRunDurability {
    fn is_durable(value: &Self) -> bool {
        matches!(value, Self::Durable)
    }

    pub const fn digest_tag(self) -> u8 {
        match self {
            Self::Durable => 0,
            Self::Recomputable => 1,
        }
    }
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
    pub run_block_bytes: u32,
    pub run_compression: RunCompression,
    /// Omitted from the canonical default encoding to preserve existing plans.
    #[serde(default, skip_serializing_if = "ScratchRunDurability::is_durable")]
    pub scratch_run_durability: ScratchRunDurability,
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
            run_block_bytes: 256 * 1024,
            run_compression: RunCompression::Raw,
            scratch_run_durability: ScratchRunDurability::Durable,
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
    pub maximum_decoded_block_bytes: u64,
    pub maximum_run_blocks: u64,
    pub maximum_run_body_bytes: u64,
    pub initial_runs: u32,
    pub merge_passes: u16,
    pub maximum_live_files: u32,
    pub maximum_operation_memory_bytes: u64,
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
        let maximum_record_encoded_bytes = u64::from(shape.maximum_key_bytes)
            .checked_add(u64::from(shape.maximum_value_bytes))
            .and_then(|bytes| bytes.checked_add(RECORD_PREFIX_CRC_BYTES))
            .ok_or_else(|| limit("maximum encoded record bytes overflow"))?;
        let maximum_decoded_block_bytes = if shape.records == 0 {
            0
        } else {
            maximum_record_encoded_bytes.max(u64::from(policy.run_block_bytes))
        };
        let maximum_run_blocks = shape.records;
        let maximum_run_body_bytes = block_body_bytes(record_encoded_bytes, maximum_run_blocks)?;
        let initial_blocks = block_count_upper(
            record_encoded_bytes,
            shape.records,
            initial_runs_u64,
            u64::from(policy.run_block_bytes),
        )?;
        let initial_file_bytes = run_bytes(record_encoded_bytes, initial_blocks, initial_runs_u64)?;
        let next_runs = ceil_div(initial_runs_u64, u64::from(policy.fan_in))?;
        let next_blocks = block_count_upper(
            record_encoded_bytes,
            shape.records,
            next_runs,
            u64::from(policy.run_block_bytes),
        )?;
        let next_file_bytes = run_bytes(record_encoded_bytes, next_blocks, next_runs)?;
        let maximum_scratch_bytes = initial_file_bytes
            .checked_add(next_file_bytes)
            .ok_or_else(|| limit("scratch byte plan overflows"))?;
        let maximum_live_files_u64 = initial_runs_u64
            .checked_add(next_runs)
            .ok_or_else(|| limit("live file plan overflows"))?;
        let maximum_live_files = u32::try_from(maximum_live_files_u64)
            .map_err(|_| limit("live file count exceeds address space"))?;
        // One verified reader temporarily owns exact bytes plus decoded
        // key/value/previous-key. The live merge heap then retains one decoded
        // record per input. Keep this architecture-stable and conservative.
        let merge_record_slots = u64::from(policy.fan_in.max(policy.output_batch_rows))
            .checked_add(3)
            .ok_or_else(|| limit("merge record slot plan overflows"))?;
        let block_frame_memory = maximum_decoded_block_bytes
            .checked_mul(3)
            .and_then(|bytes| bytes.checked_add(RUN_BLOCK_HEADER_BYTES as u64))
            .ok_or_else(|| limit("run block frame memory plan overflows"))?;
        let merge_block_memory = maximum_decoded_block_bytes
            .checked_mul(
                u64::from(policy.fan_in)
                    .checked_add(4)
                    .ok_or_else(|| limit("run block merge slot count overflows"))?,
            )
            .and_then(|bytes| bytes.checked_add(RUN_BLOCK_HEADER_BYTES as u64))
            .ok_or_else(|| limit("run block merge memory plan overflows"))?;
        let merge_memory = maximum_record_memory
            .checked_mul(merge_record_slots)
            .and_then(|bytes| {
                u64::from(policy.fan_in)
                    .checked_mul(MERGE_SOURCE_ENVELOPE_BYTES)
                    .and_then(|sources| bytes.checked_add(sources))
            })
            .and_then(|bytes| bytes.checked_add(policy.io_buffer_bytes as u64))
            .and_then(|bytes| bytes.checked_add(merge_block_memory))
            .ok_or_else(|| limit("merge memory plan overflows"))?;
        let spill_memory = (policy.run_memory_bytes as u64)
            .checked_add(policy.io_buffer_bytes as u64)
            .and_then(|bytes| bytes.checked_add(block_frame_memory))
            .ok_or_else(|| limit("spill memory plan overflows"))?;
        let metadata_memory = u64::from(maximum_live_files)
            .checked_mul(RUN_META_ENVELOPE_BYTES)
            .and_then(|bytes| bytes.checked_add(OPERATION_FIXED_ENVELOPE_BYTES))
            .ok_or_else(|| limit("external sort metadata memory plan overflows"))?;
        let maximum_operation_memory_bytes = spill_memory
            .max(merge_memory)
            .checked_add(metadata_memory)
            .ok_or_else(|| limit("external sort operation memory plan overflows"))?;
        let namespace_objects = maximum_live_files
            .checked_add(2)
            .ok_or_else(|| limit("namespace object plan overflows"))?;
        Ok(Self {
            format_major: 1,
            format_minor: 1,
            shape,
            policy,
            record_encoded_bytes,
            maximum_decoded_block_bytes,
            maximum_run_blocks,
            maximum_run_body_bytes,
            initial_runs,
            merge_passes,
            maximum_live_files,
            maximum_operation_memory_bytes,
            maximum_scratch_bytes,
            maximum_final_bytes: run_bytes(
                record_encoded_bytes,
                block_count_upper(
                    record_encoded_bytes,
                    shape.records,
                    u64::from(initial_runs != 0),
                    u64::from(policy.run_block_bytes),
                )?,
                u64::from(initial_runs != 0),
            )?,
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
    policy.run_compression.validate_declaration()?;
    if !(MIN_RUN_MEMORY_BYTES..=MAX_RUN_MEMORY_BYTES).contains(&policy.run_memory_bytes)
        || policy.maximum_records_per_run == 0
        || !(2..=64).contains(&policy.fan_in)
        || policy.maximum_initial_runs == 0
        || policy.maximum_merge_passes == 0
        || !(MIN_IO_BUFFER_BYTES..=MAX_IO_BUFFER_BYTES).contains(&policy.io_buffer_bytes)
        || !policy.io_buffer_bytes.is_power_of_two()
        || !(MIN_RUN_BLOCK_BYTES..=MAX_RUN_BLOCK_BYTES).contains(&policy.run_block_bytes)
        || !policy.run_block_bytes.is_power_of_two()
        || policy.output_batch_rows == 0
        || policy.output_batch_rows > 256
    {
        return Err(invalid("external sort policy is outside bounded limits"));
    }
    Ok(())
}

fn block_count_upper(record_bytes: u64, records: u64, runs: u64, target_bytes: u64) -> Result<u64> {
    if records == 0 {
        return Ok(0);
    }
    let paired = ceil_div(record_bytes, target_bytes)?
        .checked_mul(2)
        .and_then(|blocks| blocks.checked_add(runs))
        .ok_or_else(|| limit("run block count upper bound overflows"))?;
    Ok(records.min(paired))
}

fn block_body_bytes(records: u64, blocks: u64) -> Result<u64> {
    (RUN_BLOCK_HEADER_BYTES as u64)
        .checked_mul(blocks)
        .and_then(|overhead| records.checked_add(overhead))
        .ok_or_else(|| limit("run block body byte plan overflows"))
}

fn run_bytes(records: u64, blocks: u64, runs: u64) -> Result<u64> {
    RUN_HEADER_BYTES
        .checked_add(RUN_FOOTER_BYTES)
        .and_then(|overhead| overhead.checked_mul(runs))
        .and_then(|overhead| {
            block_body_bytes(records, blocks)
                .ok()?
                .checked_add(overhead)
        })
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
        assert_eq!(
            plan.namespace_objects,
            plan.maximum_live_files.checked_add(2).unwrap()
        );
        let maximum_record_memory = 32 + 128 + RECORD_OWNER_ENVELOPE_BYTES;
        let merge_slots = u64::from(plan.policy.fan_in.max(plan.policy.output_batch_rows)) + 3;
        let merge_memory = maximum_record_memory * merge_slots
            + u64::from(plan.policy.fan_in) * MERGE_SOURCE_ENVELOPE_BYTES
            + plan.policy.io_buffer_bytes as u64
            + plan.maximum_decoded_block_bytes * (u64::from(plan.policy.fan_in) + 4)
            + RUN_BLOCK_HEADER_BYTES as u64;
        let spill_memory = plan.policy.run_memory_bytes as u64
            + plan.policy.io_buffer_bytes as u64
            + plan.maximum_decoded_block_bytes * 3
            + RUN_BLOCK_HEADER_BYTES as u64;
        let metadata_memory = u64::from(plan.maximum_live_files) * RUN_META_ENVELOPE_BYTES
            + OPERATION_FIXED_ENVELOPE_BYTES;
        assert_eq!(
            plan.maximum_operation_memory_bytes,
            spill_memory.max(merge_memory) + metadata_memory
        );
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
        for run_block_bytes in [0, 8 * 1024, 24 * 1024, 2 * 1024 * 1024, u32::MAX] {
            let policy = SortPolicy {
                run_block_bytes,
                ..SortPolicy::default()
            };
            assert!(SortPlan::build(shape, policy).is_err());
        }
    }

    #[test]
    fn durable_default_encoding_stays_absent_and_recomputable_is_digest_bound() {
        let durable = SortPlan::build(
            SourceShape {
                records: 1,
                key_bytes: 1,
                value_bytes: 0,
                maximum_key_bytes: 1,
                maximum_value_bytes: 0,
            },
            SortPolicy::default(),
        )
        .unwrap();
        let encoded = serde_json::to_value(durable.policy).unwrap();
        assert!(encoded.get("scratch_run_durability").is_none());
        assert_eq!(
            serde_json::from_value::<SortPolicy>(encoded).unwrap(),
            durable.policy
        );

        let recomputable = SortPlan::build(
            durable.shape,
            SortPolicy {
                scratch_run_durability: ScratchRunDurability::Recomputable,
                ..durable.policy
            },
        )
        .unwrap();
        assert_eq!(
            serde_json::to_value(recomputable.policy).unwrap()["scratch_run_durability"],
            "recomputable"
        );
        assert_ne!(durable.digest().unwrap(), recomputable.digest().unwrap());
        assert_eq!(ScratchRunDurability::Durable.digest_tag(), 0);
        assert_eq!(ScratchRunDurability::Recomputable.digest_tag(), 1);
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

    #[test]
    fn block_count_formula_dominates_greedy_packing() {
        const TARGET: u64 = 4;
        const RECORDS: usize = 5;
        // Exhaust every 5-record sequence with sizes 1..=2*target and every
        // possible run boundary. This covers ordinary, exact-fit and dedicated
        // records without relying on random property-test seeds.
        let mut sizes = [1_u64; RECORDS];
        loop {
            for boundaries in 0_u32..(1 << (RECORDS - 1)) {
                let runs = u64::from(boundaries.count_ones()) + 1;
                let mut actual = 0_u64;
                let mut current = 0_u64;
                for (index, size) in sizes.iter().copied().enumerate() {
                    if index != 0 && boundaries & (1 << (index - 1)) != 0 {
                        actual += u64::from(current != 0);
                        current = 0;
                    }
                    if size > TARGET {
                        actual += u64::from(current != 0) + 1;
                        current = 0;
                    } else if current + size > TARGET {
                        actual += 1;
                        current = size;
                    } else {
                        current += size;
                    }
                }
                actual += u64::from(current != 0);
                let total = sizes.iter().sum();
                let planned = block_count_upper(total, RECORDS as u64, runs, TARGET).unwrap();
                assert!(
                    actual <= planned,
                    "sizes={sizes:?}, boundaries={boundaries:b}, actual={actual}, planned={planned}"
                );
            }
            let mut digit = 0;
            while digit < RECORDS && sizes[digit] == 2 * TARGET {
                sizes[digit] = 1;
                digit += 1;
            }
            if digit == RECORDS {
                break;
            }
            sizes[digit] += 1;
        }
    }
}
