use cognivium_common::SharedMemoryBudget;
use cognivium_page_codec::{PageCodecKey, PageCodecRuntime};

use crate::format::{DataConfig, NodeLimits, PageLimits, RetentionTable, TreeConfig};

use super::*;

fn table(table: RetentionTable) -> RetentionTableBuildConfig {
    let data = DataConfig {
        table,
        generation: 101,
        base_seq: 103,
        delta_seq: 103,
        target_decoded_page_bytes: 64 * 1024,
        codec: PageCodecKey::lz4_fast(),
        page_limits: PageLimits {
            maximum_records: 1024,
            maximum_decoded_bytes: 128 * 1024,
            maximum_encoded_bytes: 256 * 1024,
            maximum_expansion_ratio: 256,
        },
        maximum_pages: 100,
        maximum_records: 100_000,
        maximum_file_bytes: 128 * 1024 * 1024,
    };
    RetentionTableBuildConfig {
        data,
        tree: TreeConfig {
            table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            node_limits: NodeLimits::default(),
            maximum_levels: 16,
            maximum_nodes: 1024,
            maximum_file_bytes: 16 * 1024 * 1024,
        },
        scratch: LocatorScratchConfig {
            table,
            generation: data.generation,
            base_seq: data.base_seq,
            delta_seq: data.delta_seq,
            target_block_bytes: 64 * 1024,
            maximum_block_bytes: 128 * 1024,
            maximum_locators_per_block: 1024,
            maximum_file_bytes: 16 * 1024 * 1024,
        },
    }
}

fn config() -> RetentionGenerationBuildConfig {
    RetentionGenerationBuildConfig {
        schedule: table(RetentionTable::Schedule),
        chunk: table(RetentionTable::Chunk),
        evidence: table(RetentionTable::Evidence),
        claim: table(RetentionTable::Claim),
    }
}

#[test]
fn plan_covers_all_final_files_one_scratch_and_parent_memory_peak() {
    let runtime =
        PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024)).unwrap();
    let plan = plan_retention_generation(config(), &runtime).unwrap();
    assert_eq!(plan.final_file_count, 8);
    assert_eq!(plan.maximum_scratch_entries, 1);
    assert_eq!(
        plan.tables.map(|item| item.table),
        [
            RetentionTable::Schedule,
            RetentionTable::Chunk,
            RetentionTable::Evidence,
            RetentionTable::Claim,
        ]
    );
    assert_eq!(plan.maximum_final_bytes, 4 * (128 + 16) * 1024 * 1024);
    assert_eq!(
        plan.maximum_workspace_bytes,
        plan.maximum_final_bytes + plan.maximum_scratch_bytes
    );
    assert_eq!(
        plan.maximum_operation_memory_bytes,
        plan.tables
            .iter()
            .map(|item| item.maximum_operation_memory_bytes)
            .max()
            .unwrap()
    );
    assert!(
        plan.tables
            .iter()
            .all(|item| item.data_stage_memory_bytes > 0 && item.tree_stage_memory_bytes > 0)
    );
}

#[test]
fn identity_codec_scratch_and_arithmetic_errors_fail_before_work() {
    let runtime =
        PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024)).unwrap();
    let mut wrong = config();
    wrong.claim.data.generation += 1;
    assert!(plan_retention_generation(wrong, &runtime).is_err());
    let mut delta = config();
    delta.evidence.data.delta_seq += 1;
    delta.evidence.tree.delta_seq += 1;
    delta.evidence.scratch.delta_seq += 1;
    assert!(plan_retention_generation(delta, &runtime).is_err());
    let mut codec = config();
    codec.chunk.data.codec = PageCodecKey::new(9999, 1);
    assert!(plan_retention_generation(codec, &runtime).is_err());
    let mut scratch = config();
    scratch.schedule.scratch.maximum_file_bytes = 256;
    assert!(plan_retention_generation(scratch, &runtime).is_err());
    let mut overflow = config();
    overflow.schedule.data.maximum_file_bytes = u64::MAX;
    overflow.schedule.scratch.maximum_file_bytes = u64::MAX;
    assert!(plan_retention_generation(overflow, &runtime).is_err());
}
