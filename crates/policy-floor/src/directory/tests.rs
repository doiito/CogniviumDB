use super::*;
use crate::succession::{SecurityChainStep, advance_security_chain, verify_security_succession};
use std::{fs, os::unix::fs::PermissionsExt, path::Path};
#[path = "tests/competition.rs"]
mod competition;
#[path = "tests/faults.rs"]
mod fault_matrix;
#[path = "tests/initialization.rs"]
mod initialization;
#[path = "tests/protection.rs"]
mod protection;
fn work() -> ResourceBudget {
    ResourceBudget::new(
        100_000,
        16 * 1024 * 1024,
        Deadline::after(Duration::from_secs(120)),
    )
}
fn state() -> AnchorState {
    let step = SecurityChainStep {
        commit_seq: 1,
        policy_digest: [1; 32],
        labels_root: [2; 32],
        record_fingerprint: [3; 32],
    };
    AnchorState {
        policy_generation: 1,
        policy_digest: [1; 32],
        security: advance_security_chain(None, "tenant-a", step).unwrap(),
    }
}
fn proof(
    memory: &SharedMemoryBudget,
    base: AnchorState,
    byte: u8,
) -> (AnchorState, VerifiedSecuritySuccession) {
    let step = SecurityChainStep {
        commit_seq: base.security.commit_seq + 1,
        policy_digest: base.policy_digest,
        labels_root: [byte; 32],
        record_fingerprint: [byte + 1; 32],
    };
    let next = AnchorState {
        security: advance_security_chain(Some(base.security), "tenant-a", step).unwrap(),
        ..base
    };
    let proof = verify_security_succession(
        "tenant-a",
        Some(base.security),
        next.security,
        &[step],
        memory,
        &mut work(),
    )
    .unwrap();
    (next, proof)
}
fn config(root: &Path) -> DirectoryAnchorConfig {
    DirectoryAnchorConfig {
        source: root.join("source"),
        database_root: root.join("db"),
        authority: "control-a".into(),
        freshness: MAXIMUM_FRESHNESS,
        emergency_reserve_bytes: 256 * 1024 * 1024,
        faults: None,
    }
}
fn setup() -> (
    tempfile::TempDir,
    DirectorySecurityAnchors,
    SharedMemoryBudget,
) {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("db")).unwrap();
    fs::create_dir(root.path().join("source")).unwrap();
    fs::set_permissions(
        root.path().join("source"),
        fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
    let governor = DeviceIoGovernor::new(Default::default()).unwrap();
    let source = DirectorySecurityAnchors::initialize(
        config(root.path()),
        memory.clone(),
        governor,
        &mut work(),
    )
    .unwrap();
    (root, source, memory)
}
fn tenant_path(source: &DirectorySecurityAnchors) -> PathBuf {
    source.config.source.join(
        blake3::Hash::from_bytes(codec::key("tenant-a"))
            .to_hex()
            .to_string(),
    )
}
fn floor(source: &DirectorySecurityAnchors) -> PolicyFloor {
    source
        .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap()
}
#[test]
fn cached_full_head_and_floor_come_from_the_same_publication() {
    let (_root, source, memory) = setup();
    let initial = state();
    source
        .bootstrap_tenant("tenant-a", initial, &mut work())
        .unwrap();
    let first = source
        .cached_anchor_state("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    assert_eq!(first.state, initial);
    assert_eq!(first.floor, floor(&source));
    assert_eq!(
        first.floor.security.unwrap().digest,
        initial.security.digest
    );
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    first
        .verify_current(
            &source,
            "tenant-a",
            Instant::now() + Duration::from_secs(30),
        )
        .unwrap();
    let (next, proof) = proof(&memory, initial, 4);
    source
        .compare_and_publish("tenant-a", next, &proof, &mut work())
        .unwrap();
    let second = source
        .cached_anchor_state("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    assert_eq!(second.state, next);
    assert_eq!(second.floor, floor(&source));
    assert_ne!(second.floor.security, first.floor.security);
    assert!(
        first
            .verify_current(
                &source,
                "tenant-a",
                Instant::now() + Duration::from_secs(30),
            )
            .is_err()
    );
    assert!(
        source
            .verify_current(
                "tenant-a",
                &first.floor,
                Instant::now() + Duration::from_secs(30)
            )
            .is_err()
    );
}

#[test]
fn pinned_reader_does_not_block_same_head_refresh_or_new_reader() {
    let (_root, source, memory) = setup();
    let initial = state();
    source
        .bootstrap_tenant("tenant-a", initial, &mut work())
        .unwrap();
    let slot = source.slot("tenant-a").unwrap();
    let pinned = slot.snapshot.load_full().unwrap();
    let original_expiry = pinned.expires;
    let one_snapshot = memory.usage().used;

    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    let current = source
        .cached_anchor_state("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    assert_eq!(current.state, initial);
    assert!(current.floor.valid_until > original_expiry);
    assert_eq!(memory.usage().used, one_snapshot + SLOT_BYTES);

    drop(pinned);
    assert_eq!(memory.usage().used, one_snapshot);
}

#[test]
fn concurrent_readers_never_observe_routine_refresh_contention() {
    let (_root, source, memory) = setup();
    let initial = state();
    source
        .bootstrap_tenant("tenant-a", initial, &mut work())
        .unwrap();
    let source = Arc::new(source);
    let start = Arc::new(std::sync::Barrier::new(17));
    let one_snapshot = memory.usage().used;

    std::thread::scope(|scope| {
        for _ in 0..16 {
            let source = source.clone();
            let start = start.clone();
            scope.spawn(move || {
                start.wait();
                for _ in 0..512 {
                    let current = source
                        .cached_anchor_state("tenant-a", Instant::now() + Duration::from_secs(30))
                        .unwrap();
                    assert_eq!(current.state, initial);
                    std::thread::yield_now();
                }
            });
        }
        start.wait();
        for _ in 0..32 {
            source.refresh_tenant("tenant-a", &mut work()).unwrap();
        }
    });

    assert_eq!(memory.usage().used, one_snapshot);
}

#[test]
fn cached_full_head_keeps_original_invalidation_after_same_head_recovery() {
    let (_root, source, _) = setup();
    let initial = state();
    source
        .bootstrap_tenant("tenant-a", initial, &mut work())
        .unwrap();
    let first = source
        .cached_anchor_state("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    let head = tenant_path(&source).join("HEAD");
    let saved = head.with_extension("saved");
    fs::rename(&head, &saved).unwrap();
    assert!(source.refresh_tenant("tenant-a", &mut work()).is_err());
    fs::rename(&saved, &head).unwrap();
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    let recovered = source
        .cached_anchor_state("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    assert_eq!(recovered.state, first.state);
    assert_ne!(
        recovered.floor.invalidation_epoch,
        first.floor.invalidation_epoch
    );
    assert!(
        first
            .verify_current(
                &source,
                "tenant-a",
                Instant::now() + Duration::from_secs(30),
            )
            .is_err()
    );
    assert!(
        source
            .verify_current(
                "tenant-a",
                &first.floor,
                Instant::now() + Duration::from_secs(30)
            )
            .is_err()
    );
}
#[test]
fn fixed_source_codec_uses_independent_bytes_and_rejects_all_modified_fields() {
    let data = state();
    let b = codec::encode("control-a", "tenant-a", 1, data).unwrap();
    assert_eq!(b.len(), 240);
    let hash_identity = |domain: &[u8], value: &str| {
        let mut bytes = domain.to_vec();
        bytes.extend_from_slice(&(value.len() as u64).to_le_bytes());
        bytes.extend_from_slice(value.as_bytes());
        *blake3::hash(&bytes).as_bytes()
    };
    let mut golden = b"CGANCH01\x01\x00\x00\x00\x00\x00\x00\x00".to_vec();
    golden.extend_from_slice(&hash_identity(
        b"cognivium.security-anchor.authority.v1\0",
        "control-a",
    ));
    golden.extend_from_slice(&hash_identity(
        b"cognivium.security-anchor.tenant.v1\0",
        "tenant-a",
    ));
    golden.extend_from_slice(&1_u64.to_le_bytes());
    golden.extend_from_slice(&1_u64.to_le_bytes());
    golden.extend_from_slice(&[1; 32]);
    golden.extend_from_slice(&1_u64.to_le_bytes());
    golden.extend_from_slice(&1_u64.to_le_bytes());
    golden.extend_from_slice(&data.security.digest);
    golden.extend_from_slice(&[2; 32]);
    let mut full = b"cognivium.security-anchor.head.v1\0".to_vec();
    full.extend_from_slice(&golden);
    golden.extend_from_slice(blake3::hash(&full).as_bytes());
    assert_eq!(&b[..], golden);
    let mut input = b"cognivium.security-anchor.head.v1\0".to_vec();
    input.extend_from_slice(&b[..208]);
    assert_eq!(&b[208..], blake3::hash(&input).as_bytes());
    assert_eq!(
        codec::decode("control-a", "tenant-a", &b).unwrap().state,
        data
    );
    for index in 0..240 {
        let mut bad = b;
        bad[index] ^= 1;
        assert!(
            codec::decode("control-a", "tenant-a", &bad).is_err(),
            "byte{index}"
        );
    }
    assert!(codec::decode("control-b", "tenant-a", &b).is_err());
    assert!(codec::decode("control-a", "tenant-b", &b).is_err());
    assert!(codec::decode("control-a", "tenant-a", &b[..239]).is_err());
    let marker = codec::marker("control-a");
    let mut oracle = b"cognivium.security-anchor.authority-file.v1\0".to_vec();
    oracle.extend_from_slice(&marker[..48]);
    assert_eq!(&marker[48..], blake3::hash(&oracle).as_bytes());
    assert_eq!(marker.len(), 80);
    let mut golden = b"CGANCA01\x01\x00\x00\x00\x00\x00\x00\x00".to_vec();
    golden.extend_from_slice(&hash_identity(
        b"cognivium.security-anchor.authority.v1\0",
        "control-a",
    ));
    let mut signed = b"cognivium.security-anchor.authority-file.v1\0".to_vec();
    signed.extend_from_slice(&golden);
    golden.extend_from_slice(blake3::hash(&signed).as_bytes());
    assert_eq!(&marker[..], golden);
    for range in [
        8..10,
        10..16,
        16..48,
        48..80,
        80..88,
        88..96,
        96..128,
        128..136,
        136..144,
        144..176,
        176..208,
    ] {
        let mut bad = b;
        if range.start == 10 {
            bad[10] = 1;
        } else {
            bad[range].fill(0);
        }
        let mut signed = b"cognivium.security-anchor.head.v1\0".to_vec();
        signed.extend_from_slice(&bad[..208]);
        bad[208..].copy_from_slice(blake3::hash(&signed).as_bytes());
        assert!(codec::decode("control-a", "tenant-a", &bad).is_err());
    }
}
#[test]
fn actual_source_bootstrap_cas_reopen_and_repeat_confirmation_preserve_exact_heads() {
    let (root, source, memory) = setup();
    let initial = state();
    source
        .bootstrap_tenant("tenant-a", initial, &mut work())
        .unwrap();
    let first = floor(&source);
    let (next, p) = proof(&memory, initial, 4);
    let r = source
        .compare_and_publish("tenant-a", next, &p, &mut work())
        .unwrap();
    assert_eq!(r.revision, 2);
    assert!(!r.already_current);
    assert!(
        source
            .verify_current("tenant-a", &first, Instant::now() + Duration::from_secs(30))
            .is_err()
    );
    assert!(
        source
            .compare_and_publish("tenant-a", next, &p, &mut work())
            .unwrap()
            .already_current
    );
    let (fork, p) = proof(&memory, initial, 7);
    assert!(
        source
            .compare_and_publish("tenant-a", fork, &p, &mut work())
            .is_err()
    );
    assert!(
        source
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .is_err()
    );
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert_eq!(
        floor(&source).security.unwrap().digest,
        next.security.digest
    );
    drop(source);
    let reopened = DirectorySecurityAnchors::open(
        config(root.path()),
        memory.clone(),
        DeviceIoGovernor::new(Default::default()).unwrap(),
        &mut work(),
    )
    .unwrap();
    assert!(
        reopened
            .current_floor("tenant-a", Instant::now() + Duration::from_secs(30))
            .is_err()
    );
    reopened.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert_eq!(
        floor(&reopened).security.unwrap().digest,
        next.security.digest
    );
    assert!(
        reopened
            .bootstrap_tenant("tenant-a", initial, &mut work())
            .is_err()
    );
}
#[test]
fn missing_completed_head_never_reinitializes_and_failed_refresh_does_not_revive_old_receipts() {
    let (_root, source, _) = setup();
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    let old = floor(&source);
    let head = tenant_path(&source).join("HEAD");
    let bytes = fs::read(&head).unwrap();
    let _pin = File::open(&head).unwrap();
    fs::remove_file(&head).unwrap();
    assert!(
        source
            .bootstrap_tenant("tenant-a", state(), &mut work())
            .is_err()
    );
    assert!(!head.exists());
    fs::write(&head, bytes).unwrap();
    fs::set_permissions(&head, fs::Permissions::from_mode(0o600)).unwrap();
    // HEAD inode replacement with the same content is rejected by this handle.
    assert!(source.refresh_tenant("tenant-a", &mut work()).is_err());
    assert!(
        source
            .verify_current("tenant-a", &old, Instant::now() + Duration::from_secs(30))
            .is_err()
    );
}
#[test]
fn unobserved_io_failures_invalidate_epoch_but_same_inode_recovery_can_issue_new_receipts() {
    let (_root, source, _) = setup();
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    let old = floor(&source);
    let head = tenant_path(&source).join("HEAD");
    fs::set_permissions(&head, fs::Permissions::from_mode(0o640)).unwrap();
    assert!(source.refresh_tenant("tenant-a", &mut work()).is_err());
    fs::set_permissions(&head, fs::Permissions::from_mode(0o600)).unwrap();
    source.refresh_tenant("tenant-a", &mut work()).unwrap();
    assert_ne!(floor(&source).invalidation_epoch, old.invalidation_epoch);
    assert!(
        source
            .verify_current("tenant-a", &old, Instant::now() + Duration::from_secs(30))
            .is_err()
    );
}
#[test]
fn request_cache_has_no_file_io_and_other_tenant_activity_does_not_invalidate_it() {
    let (_root, source, _) = setup();
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    let old = floor(&source);
    let cached = source
        .cached_anchor_state("tenant-a", Instant::now() + Duration::from_secs(30))
        .unwrap();
    let before = serde_json::to_value(source.governor.snapshot().unwrap()).unwrap();
    for _ in 0..100 {
        source
            .verify_current("tenant-a", &old, Instant::now() + Duration::from_secs(30))
            .unwrap();
        cached
            .verify_current(
                &source,
                "tenant-a",
                Instant::now() + Duration::from_secs(30),
            )
            .unwrap();
    }
    assert_eq!(
        before,
        serde_json::to_value(source.governor.snapshot().unwrap()).unwrap()
    );
    source
        .bootstrap_tenant("tenant-b", state(), &mut work())
        .unwrap();
    source
        .verify_current("tenant-a", &old, Instant::now() + Duration::from_secs(30))
        .unwrap();
    cached
        .verify_current(
            &source,
            "tenant-a",
            Instant::now() + Duration::from_secs(30),
        )
        .unwrap();
    assert!(
        source
            .refresh_tenant(
                "tenant-b",
                &mut ResourceBudget::new(
                    0,
                    16 * 1024 * 1024,
                    Deadline::after(Duration::from_secs(30))
                )
            )
            .is_err()
    );
    source
        .verify_current("tenant-a", &old, Instant::now() + Duration::from_secs(30))
        .unwrap();
}
#[test]
fn foreign_proofs_stale_base_work_memory_capacity_and_original_deadline_are_rejected() {
    let (_root, source, memory) = setup();
    source
        .bootstrap_tenant("tenant-a", state(), &mut work())
        .unwrap();
    let (next, foreign) = proof(&SharedMemoryBudget::new(1024 * 1024), state(), 4);
    assert!(
        source
            .compare_and_publish("tenant-a", next, &foreign, &mut work())
            .is_err()
    );
    let (next, p) = proof(&memory, state(), 4);
    for mut w in [
        ResourceBudget::new(
            0,
            16 * 1024 * 1024,
            Deadline::after(Duration::from_secs(30)),
        ),
        ResourceBudget::new(100000, 1, Deadline::after(Duration::from_secs(30))),
        ResourceBudget::new(100000, 16 * 1024 * 1024, Deadline::after(Duration::ZERO)),
    ] {
        assert!(
            source
                .compare_and_publish("tenant-a", next, &p, &mut w)
                .is_err()
        );
    }
    assert_eq!(
        fs::read(tenant_path(&source).join("HEAD")).unwrap(),
        codec::encode("control-a", "tenant-a", 1, state()).unwrap()
    );
}
