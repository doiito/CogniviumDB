//! Real encrypted publication with valid, absent and stale durability facts.
use super::*;
use crate::encrypted_manifest::immutable_writer::PreparedDataOutputs;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Debug)]
enum Input {
    Verified,
    Missing,
    WrongOrdinal,
    Replaced,
    ChangedVersion,
}

pub(super) fn row(name: &str) -> PhysicalRow {
    PhysicalRow {
        resource_id: ResourceId::parse(name).unwrap(),
        commit_seq: CommitSeq(1),
        type_url: "durable.receipt".into(),
        schema_version: 1,
        operation: RowOperation::Put,
        payload: vec![7; 16],
    }
}

fn observe(mode: Input, stage: &str, path: &Path) {
    // Test-only boundaries for an external syscall audit, not a product timer.
    eprintln!(
        "DURABLE_OUTPUT_PROBE {}",
        serde_json::json!({
            "mode": format!("{mode:?}"), "stage": stage, "path": path,
            "utc_ns": SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos(),
        })
    );
}

#[test]
fn encrypted_receipt_and_missing_stale_ordinal_fallback_publish_same_rows_and_reopen() {
    let _permit = crate::test_load_admission::physical_maintenance_permit();
    for mode in [
        Input::Verified,
        Input::Missing,
        Input::WrongOrdinal,
        Input::Replaced,
        Input::ChangedVersion,
    ] {
        with_owner(|mut owner, first, f| {
            let prepared = owner
                .prepare_delta_freeze(&first, CommitSeq(1), CommitSeq(1), [row("receipt-row")])
                .unwrap();
            let path = f
                .path
                .join("base")
                .join(&prepared.manifest.logical.runs[0].file.name);
            match mode {
                Input::Replaced => {
                    let replacement = path.with_extension("replacement");
                    fs::write(&replacement, fs::read(&path).unwrap()).unwrap();
                    fs::rename(replacement, &path).unwrap();
                }
                Input::ChangedVersion => {
                    OpenOptions::new()
                        .write(true)
                        .open(&path)
                        .unwrap()
                        .set_modified(UNIX_EPOCH + Duration::from_secs(10))
                        .unwrap();
                }
                _ => {}
            }
            let outputs = match mode {
                Input::Missing => PreparedDataOutputs::default(),
                Input::WrongOrdinal => {
                    PreparedDataOutputs::single(1, prepared.prepared_data_outputs().get(0).unwrap())
                }
                _ => prepared.prepared_data_outputs(),
            };
            let original_head = fs::read(f.path.join("base/MANIFEST.head")).unwrap();
            observe(mode, "before_prepare", &path);
            let control = owner
                .prepare_control_publication_with_outputs(
                    Some(&first),
                    &prepared.manifest,
                    None,
                    outputs,
                )
                .unwrap();
            observe(mode, "after_prepare", &path);
            assert_eq!(
                fs::read(f.path.join("base/MANIFEST.head")).unwrap(),
                original_head
            );
            let view = control.file_view();
            owner
                .publish_prepared_control(control, &|point| {
                    if point == FaultPoint::SlotFileSynced {
                        assert_eq!(
                            super::control_write_peak::has_head_temp(f.path),
                            matches!(mode, Input::Verified),
                            "only the valid admitted receipt permits two temporary names: {mode:?}"
                        );
                    }
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                view.runs[0]
                    .visible(&ResourceId::parse("receipt-row").unwrap(), CommitSeq(1))
                    .unwrap()
                    .unwrap()
                    .payload,
                vec![7; 16]
            );
            assert_owner_bytes(&owner, &prepared.manifest, f.path);
            drop((view, prepared, owner));
            let (reopened, manifest) = f.reopen();
            assert_eq!(manifest.logical.durable_delta_watermark, CommitSeq(1));
            assert_eq!(
                reopened.current_view.as_ref().unwrap().runs[0]
                    .visible(&ResourceId::parse("receipt-row").unwrap(), CommitSeq(1))
                    .unwrap()
                    .unwrap()
                    .payload,
                vec![7; 16]
            );
            assert_owner_bytes(&reopened, &manifest, f.path);
        });
    }
}

#[test]
fn a_durable_output_receipt_does_not_replace_encrypted_binding_validation() {
    let _permit = crate::test_load_admission::physical_maintenance_permit();
    for supplied in [false, true] {
        with_owner(|mut owner, first, f| {
            let prepared = owner
                .prepare_delta_freeze(&first, CommitSeq(1), CommitSeq(1), [row("corrupt-receipt")])
                .unwrap();
            let path = f
                .path
                .join("base")
                .join(&prepared.manifest.logical.runs[0].file.name);
            let original_head = fs::read(f.path.join("base/MANIFEST.head")).unwrap();
            let mut corrupted = fs::read(&path).unwrap();
            corrupted[0] ^= 0xff;
            fs::write(path, corrupted).unwrap();
            let outputs = if supplied {
                prepared.prepared_data_outputs()
            } else {
                PreparedDataOutputs::default()
            };
            let error = owner
                .prepare_control_publication_with_outputs(
                    Some(&first),
                    &prepared.manifest,
                    None,
                    outputs,
                )
                .err()
                .unwrap();
            assert_eq!(error.code, "STORAGE_CORRUPT");
            assert_eq!(
                fs::read(f.path.join("base/MANIFEST.head")).unwrap(),
                original_head
            );
            drop((prepared, owner));
            let (_, reopened) = f.reopen();
            assert_eq!(reopened.generation, first.generation);
            assert!(reopened.physical.is_empty());
        });
    }
}

#[test]
fn durable_history_multiple_bases_keep_original_budget_rows_and_reopen() {
    let _permit = crate::test_load_admission::physical_maintenance_permit();
    let config = LocalStorageConfig {
        base_segment_target_rows: 1,
        ..LocalStorageConfig::default()
    };
    with_owner_config(config, |mut owner, first, f| {
        let rows = [row("receipt:a"), row("receipt:b"), row("receipt:c")];
        let deadline = cognivium_common::Deadline::after(Duration::from_secs(30));
        let admitted = owner.admit_history_metadata(&first).unwrap();
        let mut prepared = owner
            .prepare_history(
                &first,
                CommitSeq(1),
                rows.into_iter().map(Ok),
                deadline,
                admitted,
            )
            .unwrap();
        assert_eq!(prepared.manifest.logical.bases.len(), 3);
        let (view, _) = owner
            .publish_prepared_history(
                &first,
                &mut prepared,
                deadline,
                &crate::publication_faults::PublicationHooks::default(),
            )
            .unwrap();
        for (index, id) in ["receipt:a", "receipt:b", "receipt:c"]
            .into_iter()
            .enumerate()
        {
            assert_eq!(
                view.bases[index]
                    .visible(&ResourceId::parse(id).unwrap(), CommitSeq(1))
                    .unwrap()
                    .unwrap()
                    .payload,
                vec![7; 16]
            );
        }
        assert_owner_bytes(&owner, &prepared.manifest, f.path);
        drop((view, prepared, owner));
        let (reopened, manifest) = f.reopen();
        assert_eq!(manifest.logical.bases.len(), 3);
        assert_owner_bytes(&reopened, &manifest, f.path);
        for (index, id) in ["receipt:a", "receipt:b", "receipt:c"]
            .into_iter()
            .enumerate()
        {
            assert_eq!(
                reopened.current_view.as_ref().unwrap().bases[index]
                    .visible(&ResourceId::parse(id).unwrap(), CommitSeq(1))
                    .unwrap()
                    .unwrap()
                    .payload,
                vec![7; 16]
            );
        }
    });
}
