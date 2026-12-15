use std::io::Write;

use cognivium_envelope_crypto::ObjectKind;

use super::*;

fn identity() -> ObjectIdentity {
    ObjectIdentity {
        database_id: [1; 16],
        security_domain: [2; 16],
        object_id: [3; 16],
        generation: 4,
        kind: ObjectKind::Delta,
    }
}

#[test]
fn durable_output_is_bound_to_original_owner_account_path_and_ciphertext() {
    let root = tempfile::tempdir().unwrap();
    let account = SharedMemoryBudget::new(1024 * 1024);
    let owner = PhysicalMetrics::new(&account).unwrap();
    let other_owner = PhysicalMetrics::new(&account).unwrap();
    let other_account = SharedMemoryBudget::new(1024 * 1024);
    let mut staged = crate::publisher::stage_immutable(root.path(), "bound").unwrap();
    staged.write_all(b"binding-test").unwrap();
    let (path, synced) = staged.commit_with_sync_receipt().unwrap();
    let metadata = std::fs::metadata(&path).unwrap();
    let proof = PreparedDataOutput::new(
        synced.into_file_sync(),
        owner.clone(),
        account.clone(),
        identity(),
        [9; 32],
        &path,
    );
    assert_eq!(
        proof.matches(&owner, &account, &path, identity(), [9; 32], &metadata),
        cfg!(unix)
    );
    assert!(!proof.matches(
        &other_owner,
        &account,
        &path,
        identity(),
        [9; 32],
        &metadata
    ));
    assert!(!proof.matches(
        &owner,
        &other_account,
        &path,
        identity(),
        [9; 32],
        &metadata
    ));
    assert!(!proof.matches(
        &owner,
        &account,
        &path.with_file_name("another"),
        identity(),
        [9; 32],
        &metadata
    ));
    assert!(!proof.matches(&owner, &account, &path, identity(), [8; 32], &metadata));
    for changed in [
        ObjectIdentity {
            database_id: [5; 16],
            ..identity()
        },
        ObjectIdentity {
            security_domain: [5; 16],
            ..identity()
        },
        ObjectIdentity {
            object_id: [5; 16],
            ..identity()
        },
        ObjectIdentity {
            generation: 5,
            ..identity()
        },
        ObjectIdentity {
            kind: ObjectKind::Storage,
            ..identity()
        },
    ] {
        assert!(!proof.matches(&owner, &account, &path, changed, [9; 32], &metadata));
    }
    drop((proof, owner, other_owner));
    assert_eq!(account.usage().used, 0);
}

#[test]
fn durable_ordinal_range_is_bounded_and_does_not_transfer_another_files_proof() {
    let root = tempfile::tempdir().unwrap();
    let account = SharedMemoryBudget::new(1024 * 1024);
    let owner = PhysicalMetrics::new(&account).unwrap();
    let mut staged = crate::publisher::stage_immutable(root.path(), "ordinal").unwrap();
    staged.write_all(b"ordinal").unwrap();
    let (path, synced) = staged.commit_with_sync_receipt().unwrap();
    let proof = PreparedDataOutput::new(
        synced.into_file_sync(),
        owner,
        account,
        identity(),
        [9; 32],
        &path,
    );
    let range = PreparedDataOutputs::single(12, &proof);
    assert!(range.get(11).is_none());
    assert!(std::ptr::eq(range.get(12).unwrap(), &proof));
    assert!(range.get(13).is_none());
    assert!(range.get(usize::MAX).is_none());
    assert!(PreparedDataOutputs::default().get(0).is_none());
    assert!(
        PreparedDataOutputs::single(usize::MAX, &proof)
            .get(0)
            .is_none()
    );
    assert!(std::ptr::eq(
        PreparedDataOutputs::single(usize::MAX, &proof)
            .get(usize::MAX)
            .unwrap(),
        &proof
    ));
}
