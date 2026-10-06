use cognivium_common::{Digest, SharedMemoryBudget};
use cognivium_types::{CommitSeq, ProviderId};

use super::*;

const GIB: usize = 1024 * 1024 * 1024;

fn small_source(records: u64) -> ExternalBuildSourceShape {
    ExternalBuildSourceShape {
        snapshot: CommitSeq(1),
        maximum_records: records,
        maximum_input_bytes: records * 1_000,
        maximum_record_bytes: records * 1_000,
        maximum_text_bytes: records * 100,
    }
}

fn small_projection(source: ExternalBuildSourceShape) -> ExternalBuildProjection {
    let records = source.maximum_records;
    ExternalBuildProjection {
        provider: ProviderId::parse("builtin.bm25.paged").unwrap(),
        config_digest: Digest::from_blake3_bytes([1; 32]),
        source_snapshot: source.snapshot,
        source_records: records,
        source_bytes: source.maximum_input_bytes,
        source_tenant_bytes: records,
        source_resource_id_bytes: records,
        maximum_tenant_bytes: u32::from(records != 0),
        maximum_resource_id_bytes: u32::from(records != 0),
        maximum_primary_records: records * 10,
        maximum_primary_payload_bytes: records * 1_000,
        maximum_primary_record_bytes: records * 100,
        maximum_primary_batch_memory_bytes: records * 5_000,
        maximum_auxiliary_records: records * 12,
        maximum_auxiliary_payload_bytes: records * 1_200,
        maximum_auxiliary_record_bytes: records * 100,
        projection_digest: Digest::from_blake3_bytes([2; 32]),
    }
}

fn assert_fits_shared_parent(plan: ExternalBuildPlan) {
    let parent = SharedMemoryBudget::new(4 * GIB);
    // Reservation accounting only; native-model RSS is measured separately.
    let model = parent.child(3 * GIB).reserve(3 * GIB).unwrap();
    let child = parent.child(2 * GIB);
    let charge = usize::try_from(plan.memory.with_owner_overhead().unwrap().peak_bytes).unwrap();
    let admission = child.reserve(charge);
    assert!(
        admission.is_ok(),
        "small build must coexist with model reservation: plan={plan:?}, parent={:?}",
        parent.usage()
    );
    assert_eq!(plan.maximum_runs, 1);
    assert_eq!(plan.fan_in, 2);
    assert_eq!(plan.memory.peak_bytes, 272_744_704);
    assert_eq!(child.usage().used, charge);
    assert_eq!(parent.usage().used, 3 * GIB + charge);
    drop(admission);
    assert_eq!(child.usage().used, 0);
    assert_eq!(parent.usage().used, 3 * GIB);
    let too_small = parent.child(charge - 1);
    assert_eq!(
        too_small.reserve(charge).unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    assert_eq!(too_small.usage().used, 0);
    assert_eq!(parent.usage().used, 3 * GIB);
    drop(model);
    assert_eq!(parent.usage().used, 0);
}

#[test]
fn conservative_small_plan_fits_model_parent_without_relaxing_record_limits() {
    let config = PagedFullTextConfig {
        max_document_metadata_bytes: 64 * 1024 * 1024,
        ..Default::default()
    };
    for records in [0, 1] {
        let source = small_source(records);
        let plan = build_plan(
            &config,
            IndexMemoryEstimate::new(2 * 1024 * 1024, 0).unwrap(),
            source,
            run_spec(&config, b"config", source.snapshot).unwrap(),
            ExternalPlanPolicy::default(),
        )
        .unwrap();
        assert_fits_shared_parent(plan);
    }
}

#[test]
fn profiled_small_plan_fits_model_parent_without_relaxing_record_limits() {
    let config = PagedFullTextConfig {
        max_document_metadata_bytes: 64 * 1024 * 1024,
        ..Default::default()
    };
    for records in [0, 1] {
        let source = small_source(records);
        let plan = build_profiled_plan(
            &config,
            IndexMemoryEstimate::new(2 * 1024 * 1024, 0).unwrap(),
            source,
            &small_projection(source),
            run_spec(&config, b"config", source.snapshot).unwrap(),
            ExternalPlanPolicy::default(),
        )
        .unwrap();
        assert_fits_shared_parent(plan);
    }
}

#[test]
fn bounded_fan_in_never_adds_a_merge_pass_or_changes_large_run_policy() {
    for fan_in in [2, 3, 16, 256] {
        let policy = ExternalPlanPolicy {
            fan_in,
            ..Default::default()
        };
        for runs in (0..=512).chain([4_096, u32::MAX]) {
            let bounded = run_bounded_policy(policy, runs);
            assert!((2..=fan_in).contains(&bounded.fan_in));
            assert_eq!(
                u32::from(bounded.fan_in),
                u32::from(fan_in).min(runs.max(2))
            );
            assert_eq!(
                merge_passes(u64::from(runs), bounded.fan_in).unwrap(),
                merge_passes(u64::from(runs), fan_in).unwrap()
            );
            assert_eq!(bounded.run_memory_bytes, policy.run_memory_bytes);
            assert_eq!(bounded.maximum_runs, policy.maximum_runs);
            assert_eq!(bounded.maximum_merge_passes, policy.maximum_merge_passes);
            assert_eq!(bounded.maximum_scratch_bytes, policy.maximum_scratch_bytes);
            assert_eq!(bounded.maximum_final_bytes, policy.maximum_final_bytes);
        }
    }
}

#[test]
fn large_primary_or_auxiliary_output_retains_full_policy_width() {
    let config = PagedFullTextConfig::default();
    let source = small_source(1);
    let analyzer = IndexMemoryEstimate::new(2 * 1024 * 1024, 0).unwrap();
    let spec = run_spec(&config, b"config", source.snapshot).unwrap();
    for auxiliary in [false, true] {
        let mut projection = small_projection(source);
        if auxiliary {
            projection.maximum_auxiliary_records = 1_000_000;
            projection.maximum_auxiliary_payload_bytes = 256 * 1024 * 1024;
        } else {
            projection.maximum_primary_records = 1_000_000;
            projection.maximum_primary_payload_bytes = 256 * 1024 * 1024;
        }
        let plan = build_profiled_plan(
            &config,
            analyzer,
            source,
            &projection,
            spec,
            ExternalPlanPolicy::default(),
        )
        .unwrap();
        assert!(plan.maximum_runs >= u32::from(DEFAULT_FAN_IN));
        assert_eq!(plan.fan_in, DEFAULT_FAN_IN);
        assert_eq!(plan.run_memory_bytes, DEFAULT_RUN_MEMORY_BYTES);
    }
    let large_source = ExternalBuildSourceShape {
        maximum_records: 1_000_000,
        maximum_input_bytes: GIB as u64,
        ..source
    };
    let plan = build_plan(
        &config,
        analyzer,
        large_source,
        spec,
        ExternalPlanPolicy::default(),
    )
    .unwrap();
    assert!(plan.maximum_runs >= u32::from(DEFAULT_FAN_IN));
    assert_eq!(plan.fan_in, DEFAULT_FAN_IN);
}

#[test]
fn invalid_policy_is_rejected_before_width_can_be_clamped() {
    let config = PagedFullTextConfig::default();
    let source = small_source(0);
    let analyzer = IndexMemoryEstimate::new(2 * 1024 * 1024, 0).unwrap();
    let spec = run_spec(&config, b"config", source.snapshot).unwrap();
    for fan_in in [0, 1, 257] {
        let policy = ExternalPlanPolicy {
            fan_in,
            ..Default::default()
        };
        for result in [
            build_plan(&config, analyzer, source, spec, policy),
            build_profiled_plan(
                &config,
                analyzer,
                source,
                &small_projection(source),
                spec,
                policy,
            ),
        ] {
            assert_eq!(result.unwrap_err().code, "PAGED_FULLTEXT_EXTERNAL_CONTRACT");
        }
    }
}
