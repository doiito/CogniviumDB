use super::*;
use cognivium_external_sort::{
    ExternalSortCodecStats, ExternalSortIoStats, SortPolicy, SourceShape,
};

fn healthy() -> (ExternalSortIoStats, SortPlan) {
    let plan = SortPlan::build(
        SourceShape {
            records: 1,
            key_bytes: 1,
            value_bytes: 1,
            maximum_key_bytes: 1,
            maximum_value_bytes: 1,
        },
        SortPolicy::default(),
    )
    .unwrap();
    let receipt = ExternalSortIoStats {
        codec: ExternalSortCodecStats {
            raw_blocks: 1,
            raw_decode_blocks: 2,
            decoded_bytes: 1,
            encoded_bytes: 1,
            encoded_crc_calls: 3,
            ..Default::default()
        },
        data_write_bytes: 1,
        file_sync_calls: 2,
        directory_sync_calls: 2,
        workspaces_created: 1,
        workspaces_removed: 1,
        workspace_parent_syncs_completed: 1,
        owner_markers_installed: 1,
        runs_created: 1,
        runs_verified: 1,
        ..Default::default()
    };
    (receipt, plan)
}

#[test]
fn valid_receipt_uses_actual_parent_completion_not_redundant_sync_wrapper() {
    let (receipt, plan) = healthy();
    validate_external_sort_io(receipt, plan, plan, plan.maximum_scratch_bytes * 2).unwrap();
}

#[test]
fn attempts_removal_or_old_wrapper_count_cannot_forge_complete_cleanup() {
    let (valid, plan) = healthy();
    let invalid = [
        ExternalSortIoStats {
            workspace_parent_syncs_completed: 0,
            directory_sync_calls: 3,
            ..valid
        },
        ExternalSortIoStats {
            workspace_parent_syncs_completed: 2,
            ..valid
        },
        ExternalSortIoStats {
            workspaces_removed: 0,
            ..valid
        },
        ExternalSortIoStats {
            directory_sync_calls: 1,
            ..valid
        },
        ExternalSortIoStats {
            file_sync_calls: 1,
            ..valid
        },
        ExternalSortIoStats {
            owner_markers_installed: 0,
            ..valid
        },
        ExternalSortIoStats {
            runs_verified: 0,
            ..valid
        },
        ExternalSortIoStats {
            recomputable_run_sync_skips: 1,
            ..valid
        },
        ExternalSortIoStats {
            codec: ExternalSortCodecStats {
                encoded_crc_calls: 2,
                ..valid.codec
            },
            ..valid
        },
    ];
    for receipt in invalid {
        assert!(
            validate_external_sort_io(receipt, plan, plan, plan.maximum_scratch_bytes * 2).is_err()
        );
    }
}
