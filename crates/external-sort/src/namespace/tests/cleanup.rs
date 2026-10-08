use super::*;
use cognivium_common::Deadline;
use cognivium_resource_governor::DeviceIoOperationLimits;

#[test]
fn completed_rmdir_is_counted_even_when_following_parent_sync_is_refused() {
    let mut full_metadata = 0;
    for interrupted in [false, true] {
        let (_directory, root, memory) = root();
        let permit = root.acquire().unwrap();
        let path = owned_workspace(&root, Uuid::now_v7());
        fs::write(path.join("run-00000000000000000001.cgs"), b"scratch").unwrap();
        fs::write(root.root().join("foreign"), b"keep").unwrap();
        let telemetry = ExternalSortIoTelemetry::new();
        let scope = root
            .governor()
            .observe_scoped_operation(
                &memory,
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: 1024,
                    maximum_metadata_operations: if interrupted { full_metadata - 1 } else { 1000 },
                },
                Deadline::unbounded(),
            )
            .unwrap();
        let result = scope.run(|| {
            root.cleanup_owned_workspace(&path, &memory, IoContext::maintenance(), &telemetry)
        });
        let receipt = scope.seal().unwrap();
        if interrupted {
            assert_eq!(result.unwrap_err().code, "IO_OPERATION_LIMIT");
            assert_eq!(receipt.metadata_operations, full_metadata - 1);
        } else {
            result.unwrap();
            full_metadata = receipt.metadata_operations;
        }
        assert!(!path.exists());
        assert_eq!(telemetry.snapshot().unwrap().workspaces_removed, 1);
        assert_eq!(
            telemetry
                .snapshot()
                .unwrap()
                .workspace_parent_syncs_completed,
            u64::from(!interrupted),
        );
        drop(permit);
        root.reconcile(&memory).unwrap();
        assert_eq!(scope.receipt().unwrap(), receipt);
        assert_eq!(fs::read(root.root().join("foreign")).unwrap(), b"keep");
        drop(scope);
        assert_eq!(memory.usage().used, 0);
    }
}
