//! Exercise original physical versions, parent authority and reader resources.
use super::*;
use cognivium_common::positioned_io::read_exact_at;

#[test]
fn source_survives_unlink_and_replacement_and_copies_all_compression_modes() {
    for compression in [
        crate::PackCompression::Raw,
        crate::PackCompression::AdaptiveZstdLevel1,
        crate::PackCompression::AdaptiveLz4Fast,
    ] {
        let f = Fixture::new(compression);
        let values = vec![MARKER.to_vec(), b"long-private-pack-record".repeat(8192)];
        let published = f.publish(&values);
        let descriptor = published.descriptor.clone();
        let source = published.physical_source();
        fs::remove_file(&published.path).unwrap();
        fs::write(
            &published.path,
            b"replacement does not own the captured version",
        )
        .unwrap();
        let observed = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let mut observed = Vec::new();
                    let inspection = source
                        .visit_with_resources(
                            &descriptor,
                            &f.config,
                            f.resources(),
                            f.read(),
                            |seq, bytes| {
                                observed.push((seq, bytes.to_vec()));
                                Ok(())
                            },
                        )
                        .unwrap();
                    assert_eq!(inspection.descriptor, descriptor.logical);
                    observed
                })
                .join()
                .unwrap()
        });
        assert_eq!(
            observed,
            values
                .iter()
                .enumerate()
                .map(|(i, v)| (i as u64 + 1, v.clone()))
                .collect::<Vec<_>>()
        );
        assert!(
            crate::verify_encrypted_with_resources(
                &f.directory(),
                &descriptor,
                &f.config,
                f.resources(),
                f.read()
            )
            .is_err()
        );
        let mut bytes = vec![0; source.physical_bytes() as usize];
        read_exact_at(source.physical_input(), 0, &mut bytes).unwrap();
        assert_eq!(
            cognivium_common::Digest::from_blake3_bytes(source.physical_digest()),
            cognivium_common::Digest::blake3(&bytes)
        );
        assert_eq!(
            source
                .physical_input()
                .read_at(&mut [0; 1], bytes.len() as u64)
                .unwrap(),
            0
        );
        let copied = f.root.path().join("copied");
        fs::create_dir(&copied).unwrap();
        fs::write(copied.join(&descriptor.file_name), bytes).unwrap();
        assert_eq!(
            crate::verify_encrypted_with_resources(
                &copied,
                &descriptor,
                &f.config,
                f.resources(),
                f.read()
            )
            .unwrap()
            .descriptor,
            descriptor.logical
        );
        assert_eq!(f.memory.usage().used, 0);
        let debug = format!("{source:?}");
        assert!(!debug.contains(KEY_ID) && !debug.contains(&descriptor.file_name));
    }
}

#[test]
fn authenticated_open_returns_the_same_single_verified_file_and_no_namespace_fallback() {
    let f = Fixture::new(crate::PackCompression::Raw);
    let published = f.publish(&[MARKER.to_vec()]);
    let descriptor = published.descriptor.clone();
    let path = published.path.clone();
    drop(published);
    let counters = crate::RecoveryPackNamespaceCounters::default();
    let resources = f.resources().with_namespace_counters(&counters);
    let (source, inspection) = crate::open_encrypted_source_with_resources(
        &f.directory(),
        &descriptor,
        &f.config,
        resources,
        f.read(),
    )
    .unwrap();
    assert_eq!(inspection.descriptor, descriptor.logical);
    assert_eq!(counters.snapshot().verified_opens, 1);
    fs::remove_file(path).unwrap();
    source
        .verify_with_resources(&descriptor, &f.config, resources, f.read())
        .unwrap();
    assert_eq!(counters.snapshot().verified_opens, 1);
    assert_eq!(f.memory.usage().used, 0);
    drop(source);
    assert_eq!(f.memory.usage().used, 0);
}

#[test]
fn original_source_refuses_other_valid_descriptors_and_changed_public_members_before_io_or_kms() {
    let f = Fixture::new(crate::PackCompression::Raw);
    let mut published = f.publish(&[MARKER.to_vec()]);
    let original = published.descriptor.clone();
    let other = f.publish(&[b"another-valid-parent".to_vec()]);
    other
        .descriptor
        .validate(&f.config, f.read().expected)
        .unwrap();
    let before = f.governor.snapshot().unwrap().classes;
    let decrypts = f.provider.decrypted.load(Ordering::Relaxed);
    published.descriptor = other.descriptor.clone();
    published.path = other.path.clone();
    assert!(
        published
            .physical_source()
            .verify_with_resources(&published.descriptor, &f.config, f.resources(), f.read())
            .is_err()
    );
    assert_eq!(f.governor.snapshot().unwrap().classes, before);
    assert_eq!(f.provider.decrypted.load(Ordering::Relaxed), decrypts);
    published
        .physical_source()
        .verify_with_resources(&original, &f.config, f.resources(), f.read())
        .unwrap();
    let (source, changed_descriptor) = published.into_source_and_descriptor();
    assert!(
        source
            .verify_with_resources(&changed_descriptor, &f.config, f.resources(), f.read())
            .is_err()
    );
    source
        .verify_with_resources(&original, &f.config, f.resources(), f.read())
        .unwrap();
}

#[test]
fn wrong_independent_root_epoch_or_key_refuses_before_io_and_provider() {
    let f = Fixture::new(crate::PackCompression::Raw);
    let published = f.publish(&[MARKER.to_vec()]);
    let before = f.governor.snapshot().unwrap().classes;
    let keys = ["arn:aws:kms:local:key/another-root"];
    for mode in 0..4 {
        let mut read = f.read();
        match mode {
            0 => read.expected.database_id[0] ^= 1,
            1 => read.expected.security_domain[0] ^= 1,
            2 => read.expected.generation += 1,
            _ => read.expected.allowed_key_ids = &keys,
        }
        assert!(
            published
                .physical_source()
                .verify_with_resources(&published.descriptor, &f.config, f.resources(), read)
                .is_err()
        );
        assert_eq!(f.governor.snapshot().unwrap().classes, before);
        assert_eq!(f.provider.decrypted.load(Ordering::Relaxed), 0);
        assert_eq!(f.memory.usage().used, 0);
    }
}

#[test]
fn original_ciphertext_damage_short_and_extra_eof_fail_before_kms_and_refund() {
    for mode in 0..3 {
        let f = Fixture::new(crate::PackCompression::Raw);
        let published = f.publish(&[MARKER.to_vec()]);
        let mut bytes = fs::read(&published.path).unwrap();
        match mode {
            0 => {
                let end = bytes.len() - 1;
                bytes[end] ^= 1;
            }
            1 => {
                bytes.pop();
            }
            _ => bytes.push(99),
        }
        fs::write(&published.path, &bytes).unwrap();
        let mut called = false;
        assert!(
            published
                .physical_source()
                .visit_with_resources(
                    &published.descriptor,
                    &f.config,
                    f.resources(),
                    f.read(),
                    |_, _| {
                        called = true;
                        Ok(())
                    }
                )
                .is_err()
        );
        assert!(!called);
        assert_eq!(f.provider.decrypted.load(Ordering::Relaxed), 0);
        assert_eq!(f.memory.usage().used, 0);
        if mode == 2 {
            let mut extra = [0];
            assert_eq!(
                published
                    .physical_source()
                    .physical_input()
                    .read_at(&mut extra, published.descriptor.physical_bytes)
                    .unwrap(),
                1
            );
            assert_eq!(extra, [99]);
        }
    }
}

#[test]
fn read_parent_exact_and_one_short_keep_the_same_account_and_refund_after_failure() {
    let f = Fixture::new(crate::PackCompression::Raw);
    let published = f.publish(&[MARKER.to_vec()]);
    let parent = SharedMemoryBudget::new(2 * 1024 * 1024);
    let mut read = f.read();
    read.memory = &parent;
    let source = published.physical_source();
    source
        .verify_with_resources(&published.descriptor, &f.config, f.resources(), read)
        .unwrap();
    let required = parent.usage().peak;
    assert!(required > 0 && parent.usage().used == 0);
    let exact = parent.reserve(parent.usage().limit - required).unwrap();
    source
        .verify_with_resources(&published.descriptor, &f.config, f.resources(), read)
        .unwrap();
    assert_eq!(parent.usage().peak, parent.usage().limit);
    drop(exact);
    assert_eq!(parent.usage().used, 0);
    let short = parent.reserve(parent.usage().limit - required + 1).unwrap();
    let before = f.governor.snapshot().unwrap().classes;
    let decrypts = f.provider.decrypted.load(Ordering::Relaxed);
    let error = source
        .verify_with_resources(&published.descriptor, &f.config, f.resources(), read)
        .unwrap_err();
    assert!(error.retryable);
    assert_eq!(f.provider.decrypted.load(Ordering::Relaxed), decrypts);
    assert_eq!(f.governor.snapshot().unwrap().classes, before);
    assert_eq!(parent.usage().used, parent.usage().limit - required + 1);
    drop(short);
    assert_eq!(parent.usage().used, 0);
    source
        .verify_with_resources(&published.descriptor, &f.config, f.resources(), read)
        .unwrap();
}

#[test]
fn expired_read_refuses_before_memory_pressure_io_or_kms() {
    let f = Fixture::new(crate::PackCompression::Raw);
    let published = f.publish(&[MARKER.to_vec()]);
    let tiny = SharedMemoryBudget::new(1);
    let mut read = f.read();
    read.memory = &tiny;
    let before = f.governor.snapshot().unwrap().classes;
    let error = published
        .physical_source()
        .verify_with_resources(
            &published.descriptor,
            &f.config,
            f.resources()
                .with_deadline(cognivium_common::Deadline::after(Duration::ZERO)),
            read,
        )
        .unwrap_err();
    assert_eq!(error.code, "IO_ADMISSION_TIMEOUT");
    assert!(error.retryable);
    assert_eq!(f.governor.snapshot().unwrap().classes, before);
    assert_eq!(f.provider.decrypted.load(Ordering::Relaxed), 0);
    assert_eq!(tiny.usage().used, 0);
}

#[test]
fn publication_name_requires_the_original_inode_even_for_identical_ciphertext_and_bare_debug_is_redacted()
 {
    let f = Fixture::new(crate::PackCompression::Raw);
    let published = f.publish(&[MARKER.to_vec()]);
    let source = published.physical_source();
    let counters = crate::RecoveryPackNamespaceCounters::default();
    let resources = f.resources().with_namespace_counters(&counters);
    source
        .require_namespace_binding(&published.path, resources)
        .unwrap();
    assert_eq!(counters.snapshot().verified_opens, 0);
    let original = fs::read(&published.path).unwrap();
    fs::remove_file(&published.path).unwrap();
    fs::write(&published.path, original).unwrap();
    // Identical bytes and valid crypto cannot grant ownership of another inode.
    crate::verify_encrypted_with_resources(
        &f.directory(),
        &published.descriptor,
        &f.config,
        resources,
        f.read(),
    )
    .unwrap();
    let error = source
        .require_namespace_binding(&published.path, resources)
        .unwrap_err();
    assert_eq!(error.code, "RECOVERY_PACK_CORRUPT");
    assert!(error.message.contains("publication namespace"));
    source
        .verify_with_resources(&published.descriptor, &f.config, resources, f.read())
        .unwrap();
    let debug = format!("{:?}", source.physical_input());
    assert!(
        !debug.contains(KEY_ID)
            && !debug.contains(&published.descriptor.file_name)
            && !debug.contains("fd:")
    );
}
