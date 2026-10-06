use super::*;
use crate::formats::*;
use std::cell::Cell;
use std::collections::BTreeMap;

fn assert_header(bytes: &[u8], descriptor: ControlFormatDescriptor) {
    assert_eq!(bytes.len(), descriptor.fixed_bytes());
    assert_eq!(
        u16::from_le_bytes(bytes[8..10].try_into().unwrap()),
        descriptor.major()
    );
    if let Some(minor) = descriptor.minor() {
        assert_eq!(u16::from_le_bytes(bytes[10..12].try_into().unwrap()), minor);
        assert_eq!(
            u32::from_le_bytes(bytes[16..20].try_into().unwrap()) as usize,
            bytes.len()
        );
    } else {
        assert_eq!(
            u16::from_le_bytes(bytes[10..12].try_into().unwrap()) as usize,
            bytes.len()
        );
    }
}

#[test]
fn every_real_encoder_agrees_with_its_descriptor() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("control");
    let (plan, workload, environment) = completed_report_store(&root);
    assert_header(&plan.encode().unwrap(), PLAN);
    assert_header(&workload.encode().unwrap(), WORKLOAD);
    assert_header(
        &workload_event(&plan, &workload, 0, [0; 32], 0)
            .encode(&plan)
            .unwrap(),
        EVENT,
    );
    let request = WindowRequest::new(&plan, &workload, 0, 1, [0; 32], None, None, 1_000).unwrap();
    assert_header(&request.encode(&plan, &workload).unwrap(), REQUEST);
    let receipt = receipt_for(&plan, &workload, &request, 0, 2, [6; 32]);
    assert_header(
        &receipt.encode(&plan, &workload, &request).unwrap(),
        RECEIPT,
    );
    assert_header(
        &diagnostic(&plan, 0, 1, [0; 32]).encode(&plan).unwrap(),
        DIAGNOSTIC,
    );
    for (path, _) in authority_states(&root, &plan, &workload) {
        assert_header(&fs::read(path).unwrap(), AUTHORITY_STATE);
    }
    let owner = fs::read(root.join("OWNER.bin")).unwrap();
    assert_header(&owner, OWNER);
    crate::owner_wire::decode_owner(
        owner.as_slice().try_into().unwrap(),
        plan.run_id,
        plan.digest().unwrap(),
    )
    .unwrap();
    for offset in 0..owner.len() {
        let mut damaged = owner.clone();
        damaged[offset] ^= 1;
        assert!(
            crate::owner_wire::decode_owner(
                damaged.as_slice().try_into().unwrap(),
                plan.run_id,
                plan.digest().unwrap()
            )
            .is_err()
        );
    }
    let report = SoakStore::publish_final_report(&root, environment).unwrap();
    let value: serde_json::Value = serde_json::from_slice(report.bytes()).unwrap();
    assert_eq!(value["major"], FINAL_REPORT.major());
    assert_eq!(value["minor"], FINAL_REPORT.minor().unwrap());
    assert!(report.bytes().len() <= FINAL_REPORT.maximum_bytes());
    assert_eq!(
        VerifiedFinalReport::decode(report.bytes())
            .unwrap()
            .digest(),
        report.digest()
    );
}

pub(super) fn directory_snapshot(root: &Path) -> BTreeMap<PathBuf, (bool, u32, Vec<u8>)> {
    fn visit(root: &Path, path: &Path, output: &mut BTreeMap<PathBuf, (bool, u32, Vec<u8>)>) {
        let metadata = fs::symlink_metadata(path).unwrap();
        assert!(!metadata.is_symlink());
        let directory = metadata.is_dir();
        let bytes = if directory {
            Vec::new()
        } else {
            fs::read(path).unwrap()
        };
        output.insert(
            path.strip_prefix(root).unwrap().to_path_buf(),
            (directory, metadata.permissions().mode(), bytes),
        );
        if directory {
            for entry in fs::read_dir(path).unwrap() {
                visit(root, &entry.unwrap().path(), output);
            }
        }
    }
    let mut output = BTreeMap::new();
    visit(root, root, &mut output);
    output
}

#[test]
fn rejected_identity_preserves_pending_and_missing_or_corrupt_state() {
    for diagnostic_pending in [false, true] {
        for state_case in 0..4 {
            let temporary = tempdir().unwrap();
            let root = temporary.path().join("control");
            let (plan, workload, _) = completed_report_store(&root);
            let (previous, head) = {
                let store = SoakStore::open(&root).unwrap();
                (
                    store.previous_event_digest(),
                    store.last_database_head().unwrap(),
                )
            };
            let pending = if diagnostic_pending {
                let path = root.join("diagnostics/.00000000000000000001-0000000001.pending");
                fs::write(
                    &path,
                    diagnostic(&plan, 1, 1, [0; 32]).encode(&plan).unwrap(),
                )
                .unwrap();
                path
            } else {
                let path = root.join("events/.00000000000000000001.pending");
                fs::write(
                    &path,
                    workload_event(&plan, &workload, 1, previous, head)
                        .encode(&plan)
                        .unwrap(),
                )
                .unwrap();
                path
            };
            let states = authority_states(&root, &plan, &workload);
            match state_case {
                0 => {}
                1 => fs::remove_file(&states.last().unwrap().0).unwrap(),
                2 => fs::write(&states.last().unwrap().0, b"corrupt-state").unwrap(),
                3 => {
                    for (path, _) in &states {
                        fs::write(path, b"corrupt-state").unwrap();
                    }
                }
                _ => unreachable!(),
            }
            let before = directory_snapshot(&root);
            let calls = Cell::new(0);
            let error = SoakStore::open_checked(&root, |actual, actual_workload| {
                calls.set(calls.get() + 1);
                assert_eq!(actual, &plan);
                assert_eq!(actual_workload, &workload);
                assert_ne!(actual.expected_formats_digest, control_formats_digest());
                // Admission is inside the same writer lock, not a preflight.
                assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CONFLICT");
                Err(cognivium_common::StableError::new(
                    "SOAK_UNSUPPORTED_FORMAT",
                    "test identity rejection",
                ))
            })
            .unwrap_err();
            assert_eq!(error.code, "SOAK_UNSUPPORTED_FORMAT");
            assert_eq!(calls.get(), 1);
            assert_eq!(directory_snapshot(&root), before);
            assert!(pending.exists());
            // The lock was released. Matching admission still executes recovery.
            let reopened = SoakStore::open_checked(&root, |actual, actual_workload| {
                assert_eq!(actual, &plan);
                assert_eq!(actual_workload, &workload);
                Ok(())
            })
            .unwrap();
            assert_eq!(
                reopened.event_count(),
                if diagnostic_pending { 1 } else { 2 }
            );
            assert_eq!(reopened.diagnostic_count(), u64::from(diagnostic_pending));
            assert!(!pending.exists());
            drop(reopened);
            assert!(SoakStore::inspect(&root).is_ok());
        }
    }
}

#[test]
fn admission_unwind_releases_lock_without_publishing_or_cleaning() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("control");
    let (plan, workload) = bound_plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan, workload).unwrap());
    let before = directory_snapshot(&root);
    let outcome = std::panic::catch_unwind(|| {
        let _ = SoakStore::open_checked(&root, |_, _| panic!("admission test unwind"));
    });
    assert!(outcome.is_err());
    assert_eq!(directory_snapshot(&root), before);
    assert!(SoakStore::open(&root).is_ok());
}
