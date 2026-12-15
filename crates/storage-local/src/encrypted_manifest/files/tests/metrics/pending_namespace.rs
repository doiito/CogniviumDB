//! A lost pre-barrier name is never a dependency of the selected durable head.
use super::*;

#[test]
fn slot_failure_before_namespace_barrier_keeps_old_head_without_new_data_name() {
    let _permit = crate::test_load_admission::physical_maintenance_permit();
    with_owner(|mut owner, first, f| {
        let prepared = owner
            .prepare_delta_freeze(
                &first,
                CommitSeq(1),
                CommitSeq(1),
                [PhysicalRow {
                    resource_id: ResourceId::parse("pending-namespace").unwrap(),
                    commit_seq: CommitSeq(1),
                    type_url: "namespace.test".into(),
                    schema_version: 1,
                    operation: RowOperation::Put,
                    payload: vec![1; 16],
                }],
            )
            .unwrap();
        let data = f
            .path
            .join("base")
            .join(&prepared.manifest.logical.runs[0].file.name);
        let previous = fs::read(f.path.join("base/MANIFEST.head")).unwrap();
        let control = owner
            .prepare_control_publication_with_outputs(
                Some(&first),
                &prepared.manifest,
                None,
                prepared.prepared_data_outputs(),
            )
            .unwrap();
        let result = owner.publish_prepared_control(control, &|point| {
            if point == FaultPoint::SlotReplaced {
                // A staged ciphertext may exist before the directory barrier;
                // the selected HEAD must still be the original complete one.
                assert_eq!(
                    fs::read(f.path.join("base/MANIFEST.head")).unwrap(),
                    previous
                );
                assert!(fs::read_dir(f.path.join("base")).unwrap().any(|entry| {
                    entry
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with(".MANIFEST.head.tmp-")
                }));
                return Err(cognivium_common::StableError::new(
                    "INJECTED_IO_ERROR",
                    "before shared directory barrier",
                ));
            }
            Ok(())
        });
        assert_eq!(result.unwrap_err().code, "INJECTED_IO_ERROR");
        assert!(owner.recovery_status().recovery_required);
        assert_eq!(
            fs::read(f.path.join("base/MANIFEST.head")).unwrap(),
            previous
        );
        drop((prepared, owner));
        // Model loss of this not-yet-durable entry. This is not a hardware
        // power-cut claim; the newly written inactive slot must remain unused.
        fs::remove_file(data).unwrap();
        let (reopened, manifest) = f.reopen();
        assert_eq!(manifest, first);
        assert!(manifest.logical.runs.is_empty());
        assert_owner_bytes(&reopened, &manifest, f.path);
    });
}
