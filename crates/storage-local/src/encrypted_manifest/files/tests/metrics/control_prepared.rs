//! Real prepared Control transport; final consumption must not revisit KMS.
use super::*;

fn canonical(manifest: &EncryptedManifest, f: Fixture<'_>) -> Vec<u8> {
    manifest
        .encode_plaintext(f.config, DATABASE_ID, SECURITY_DOMAIN, &[KEY_ID])
        .unwrap()
}

#[test]
fn owned_unpublished_run_discard_rejects_other_ledger_and_advanced_parent_without_io() {
    for advance_parent in [false, true] {
        with_owner(|mut owner, first, f| {
            let prepared = owner
                .prepare_delta_freeze(
                    &first,
                    CommitSeq(1),
                    CommitSeq(1),
                    [PhysicalRow {
                        resource_id: ResourceId::parse("owned-discard-row").unwrap(),
                        commit_seq: CommitSeq(1),
                        type_url: "owned.discard".into(),
                        schema_version: 1,
                        operation: RowOperation::Put,
                        payload: vec![1; 8],
                    }],
                )
                .unwrap();
            let name = prepared
                .manifest
                .logical
                .runs
                .last()
                .unwrap()
                .file
                .name
                .clone();
            let (mut foreign, _) = f.reopen();
            if advance_parent {
                owner
                    .publish_from(Some(&first), &next_generation(&first))
                    .unwrap();
            }
            let io = f.governor.snapshot().unwrap();
            let bytes = disk_total(f.path);
            let calls = (
                f.provider.next.load(Ordering::SeqCst),
                f.provider.decrypted.load(Ordering::SeqCst),
            );
            let result = if advance_parent {
                owner.discard_prepared_delta(&prepared, || panic!("stale parent reached deletion"))
            } else {
                foreign
                    .discard_prepared_delta(&prepared, || panic!("foreign ledger reached deletion"))
            };
            assert_eq!(result.unwrap_err().code, "STORAGE_CORRUPT");
            assert_eq!(f.governor.snapshot().unwrap().classes, io.classes);
            assert_eq!(disk_total(f.path), bytes);
            assert!(f.path.join("base").join(name).is_file());
            assert_eq!(
                (
                    f.provider.next.load(Ordering::SeqCst),
                    f.provider.decrypted.load(Ordering::SeqCst)
                ),
                calls
            );
        });
    }
}

#[test]
fn prepared_control_uses_original_keys_once_and_reopens_authenticated_generation() {
    with_owner(|mut owner, first, f| {
        let baseline = f.memory.usage().used;
        let next = next_generation(&first);
        let ready = owner
            .prepare_control_publication(Some(&first), &next, None)
            .unwrap();
        let calls = (
            f.provider.next.load(Ordering::SeqCst),
            f.provider.decrypted.load(Ordering::SeqCst),
        );
        let usage = f.memory.usage();
        let pressure = f.memory.reserve(usage.limit - usage.used - 1).unwrap();
        f.provider.fail_generate.store(true, Ordering::SeqCst);
        let result = owner.publish_prepared_control(ready, &|_| Ok(())).unwrap();
        assert_eq!(result.generation, next.generation);
        assert_eq!(
            (
                f.provider.next.load(Ordering::SeqCst),
                f.provider.decrypted.load(Ordering::SeqCst)
            ),
            calls
        );
        assert_eq!(f.memory.usage().used, baseline + pressure.bytes());
        drop(pressure);
        assert_owner_bytes(&owner, &next, f.path);
        drop(owner);
        let (reopened, manifest) = f.reopen();
        assert_eq!(canonical(&manifest, f), canonical(&next, f));
        assert!(!reopened.recovery_status().recovery_required);
    });
}

#[test]
fn prepared_control_rejects_real_parent_advance_before_io_or_more_provider_calls() {
    with_owner(|mut owner, first, f| {
        let next = next_generation(&first);
        let ready = owner
            .prepare_control_publication(Some(&first), &next, None)
            .unwrap();
        let competing = next_generation(&first);
        owner.publish_from(Some(&first), &competing).unwrap();
        let calls = (
            f.provider.next.load(Ordering::SeqCst),
            f.provider.decrypted.load(Ordering::SeqCst),
        );
        let io = f.governor.snapshot().unwrap();
        let bytes = owner.physical_metrics.snapshot().unwrap();
        f.provider.fail_generate.store(true, Ordering::SeqCst);
        assert_eq!(
            owner
                .publish_prepared_control(ready, &|_| Ok(()))
                .unwrap_err()
                .code,
            "STORAGE_CONTROL_STALE"
        );
        assert_eq!(
            (
                f.provider.next.load(Ordering::SeqCst),
                f.provider.decrypted.load(Ordering::SeqCst)
            ),
            calls
        );
        assert_eq!(f.governor.snapshot().unwrap().classes, io.classes);
        assert_eq!(owner.physical_metrics.snapshot().unwrap(), bytes);
        assert!(!owner.recovery_status().recovery_required);
        drop(owner);
        assert_eq!(canonical(&f.reopen().1, f), canonical(&competing, f));
    });
}

#[test]
fn prepared_control_rejects_same_root_different_real_ledger_without_io() {
    with_owner(|mut owner, first, f| {
        let next = next_generation(&first);
        let ready = owner
            .prepare_control_publication(Some(&first), &next, None)
            .unwrap();
        let (mut foreign, _) = f.reopen();
        let io = f.governor.snapshot().unwrap();
        let calls = (
            f.provider.next.load(Ordering::SeqCst),
            f.provider.decrypted.load(Ordering::SeqCst),
        );
        assert_eq!(
            foreign
                .publish_prepared_control(ready, &|_| Ok(()))
                .unwrap_err()
                .code,
            "STORAGE_CONTROL_STALE"
        );
        assert_eq!(f.governor.snapshot().unwrap().classes, io.classes);
        assert_eq!(
            (
                f.provider.next.load(Ordering::SeqCst),
                f.provider.decrypted.load(Ordering::SeqCst)
            ),
            calls
        );
        assert!(!foreign.recovery_status().recovery_required);
        assert!(!owner.recovery_status().recovery_required);
    });
}
