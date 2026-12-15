use cognivium_envelope_crypto::MAX_HEADER_BYTES;
use cognivium_replication_api::{
    LineageId, REPLICATION_FORMAT_VERSION, ReplicationBatch, ReplicationCodec, ReplicationPage,
    ReplicationSeed, SourceId,
};

use super::*;
use crate::framed_object::exact_physical_bytes;
use crate::model::EncryptedObjectDescriptor;

const DATABASE_ID: [u8; 16] = [31; 16];
const DOMAIN: [u8; 16] = [32; 16];
const KEY_ID: &str = "arn:aws:kms:local:key/replication-control-test";

fn binding(logical_bytes: u64, marker: u8) -> FramedObjectBinding {
    let header_bytes = MAX_HEADER_BYTES as u32;
    FramedObjectBinding {
        logical_bytes,
        logical_digest: [marker; 32],
        physical_bytes: exact_physical_bytes(logical_bytes, header_bytes).unwrap(),
        physical_digest: [marker.wrapping_add(1); 32],
        header_bytes,
        header_digest: [marker.wrapping_add(2); 32],
        terminal_digest: [marker.wrapping_add(3); 32],
        data_frames: u32::try_from(
            logical_bytes.div_ceil(cognivium_envelope_crypto::MAX_FRAME_PLAINTEXT_BYTES as u64),
        )
        .unwrap(),
    }
}

fn seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("control-lineage").unwrap(),
        source_id: SourceId::parse("control-source").unwrap(),
        term: 7,
        base_commit_seq: 5,
        backup_manifest_digest: Digest::blake3(b"control-seed-backup"),
    }
}

fn batch(state: &ReplicationSourceState, last: u64, marker: u8) -> ReplicationBatch {
    let first = state.exported_head + 1;
    let records = last - first + 1;
    let mut batch = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: state.seed.lineage_id.clone(),
        source_id: state.source_id.clone(),
        term: state.term,
        seed_digest: state.seed.canonical_digest(),
        first_commit_seq: first,
        last_commit_seq: last,
        record_count: records,
        previous_package_digest: state.last_package_digest.clone(),
        payload_bytes: u64::from(marker) + 8,
        payload_digest: Digest::blake3(&[marker; 13]),
        pages: vec![ReplicationPage {
            ordinal: 0,
            first_commit_seq: first,
            last_commit_seq: last,
            encoded_offset: 0,
            encoded_bytes: u32::from(marker) + 8,
            decoded_bytes: u32::from(marker) + 8,
            codec: ReplicationCodec::Raw,
            decoded_crc32: u32::from(marker),
        }],
        package_digest: Digest::blake3(b"pending"),
    };
    batch.package_digest = batch.canonical_digest();
    batch.validate().unwrap();
    batch
}

fn reference(state: &ReplicationSourceState, last: u64, marker: u8) -> EncryptedPackageReference {
    let config = EncryptedReplicationConfig::default();
    let batch = batch(state, last, marker);
    let manifest = EncryptedObjectDescriptor::new(
        ObjectIdentity {
            database_id: DATABASE_ID,
            security_domain: DOMAIN,
            object_id: [marker; 16],
            generation: last,
            kind: ObjectKind::Replication,
        },
        KEY_ID.into(),
        binding(1024, marker),
    )
    .unwrap();
    EncryptedPackageReference::new(
        DATABASE_ID,
        DOMAIN,
        batch,
        manifest,
        KEY_ID.into(),
        &[KEY_ID],
        config,
    )
    .unwrap()
}

fn control_descriptor(generation: u64, logical_bytes: u64, marker: u8) -> ControlObjectDescriptor {
    ControlObjectDescriptor::new(
        ObjectIdentity {
            database_id: DATABASE_ID,
            security_domain: DOMAIN,
            object_id: [marker; 16],
            generation,
            kind: ObjectKind::Control,
        },
        KEY_ID.into(),
        binding(logical_bytes, marker),
        EncryptedReplicationConfig::default().max_catalog_entry_bytes,
    )
    .unwrap()
}

#[test]
fn fixed_control_roles_are_independent_and_context_bound() {
    let source = fixed_control_identity(DATABASE_ID, DOMAIN, FixedControlRole::SourceHead).unwrap();
    let retention =
        fixed_control_identity(DATABASE_ID, DOMAIN, FixedControlRole::RetentionHead).unwrap();
    let backup =
        fixed_control_identity(DATABASE_ID, DOMAIN, FixedControlRole::BackupAnchor).unwrap();
    assert_ne!(source.object_id, retention.object_id);
    assert_ne!(source.object_id, backup.object_id);
    assert_eq!(source.kind, ObjectKind::Control);
    assert_eq!(backup.kind, ObjectKind::Backup);
    assert_ne!(
        source.object_id,
        fixed_control_identity([33; 16], DOMAIN, FixedControlRole::SourceHead)
            .unwrap()
            .object_id
    );
    assert!(fixed_control_identity([0; 16], DOMAIN, FixedControlRole::SourceHead).is_err());
}

#[test]
fn catalog_chain_and_source_head_round_trip_without_history_rewrite() {
    let config = EncryptedReplicationConfig::default();
    let snapshot = Digest::blake3(b"hook-trust-snapshot");
    let initial_state = ReplicationSourceState::from_seed(seed()).unwrap();
    let initial = EncryptedSourceHead::from_seed(
        DATABASE_ID,
        DOMAIN,
        snapshot.clone(),
        initial_state.clone(),
        config,
    )
    .unwrap();
    let first = AuthenticatedCatalogEntry::from_publication(
        DATABASE_ID,
        DOMAIN,
        snapshot.clone(),
        &initial_state,
        reference(&initial_state, 7, 41),
        None,
        Vec::new(),
        &[KEY_ID],
        config,
    )
    .unwrap();
    let first_bytes = first.canonical_bytes(config).unwrap();
    let first_descriptor =
        control_descriptor(first.source_state().revision, first_bytes.len() as u64, 51);
    let first_head = initial
        .install_catalog_entry(&first, first_descriptor.clone(), &[KEY_ID], config)
        .unwrap();
    first_head.require_tail_entry(&first).unwrap();

    let transition = ReplicationTermTransition {
        lineage_id: first_head.state().seed.lineage_id.clone(),
        previous_source_id: first_head.state().source_id.clone(),
        next_source_id: SourceId::parse("control-source-next").unwrap(),
        previous_term: first_head.state().term,
        next_term: first_head.state().term + 1,
        installed_head: first_head.state().exported_head,
        last_package_digest: first_head.state().last_package_digest.clone(),
        seed_digest: first_head.state().seed.canonical_digest(),
    };
    let transitioned_head = first_head
        .advance_term(&transition, &[KEY_ID], config)
        .unwrap();
    transitioned_head.require_tail_entry(&first).unwrap();

    let second = AuthenticatedCatalogEntry::from_publication(
        DATABASE_ID,
        DOMAIN,
        snapshot.clone(),
        transitioned_head.state(),
        reference(transitioned_head.state(), 9, 42),
        Some(first.parent(first_descriptor).unwrap()),
        vec![transition],
        &[KEY_ID],
        config,
    )
    .unwrap();
    let second_bytes = second.canonical_bytes(config).unwrap();
    let second_descriptor = control_descriptor(
        second.source_state().revision,
        second_bytes.len() as u64,
        52,
    );
    let second_head = transitioned_head
        .install_catalog_entry(&second, second_descriptor, &[KEY_ID], config)
        .unwrap();
    second_head.require_tail_entry(&second).unwrap();
    assert_eq!(second_head.state().exported_head, 9);
    assert_eq!(
        second_head.state().source_id.as_str(),
        "control-source-next"
    );
    assert!(second_head.pending_term_transitions().is_empty());
    assert_eq!(second_head.body.catalog_entries, 2);

    let head_bytes = second_head.canonical_bytes(config).unwrap();
    let decoded = EncryptedSourceHead::decode_canonical(
        &head_bytes,
        DATABASE_ID,
        DOMAIN,
        &snapshot,
        &[KEY_ID],
        config,
    )
    .unwrap();
    decoded.require_tail_entry(&second).unwrap();
    assert_eq!(decoded.body_digest(), second_head.body_digest());
    assert!(
        EncryptedSourceHead::decode_canonical(
            &head_bytes,
            DATABASE_ID,
            DOMAIN,
            &Digest::blake3(b"different-hook-snapshot"),
            &[KEY_ID],
            config,
        )
        .is_err()
    );
    assert_eq!(
        AuthenticatedCatalogEntry::decode_canonical(
            &second_bytes,
            DATABASE_ID,
            DOMAIN,
            &[KEY_ID],
            config,
        )
        .unwrap(),
        second
    );
}

#[test]
fn catalog_reclamation_boundary_is_canonical_and_rejects_tampering() {
    let config = EncryptedReplicationConfig::default();
    let snapshot = Digest::blake3(b"reclamation-model-hook");
    let initial_state = ReplicationSourceState::from_seed(seed()).unwrap();
    let initial = EncryptedSourceHead::from_seed(
        DATABASE_ID,
        DOMAIN,
        snapshot.clone(),
        initial_state.clone(),
        config,
    )
    .unwrap();
    let first = AuthenticatedCatalogEntry::from_publication(
        DATABASE_ID,
        DOMAIN,
        snapshot.clone(),
        &initial_state,
        reference(&initial_state, 7, 71),
        None,
        Vec::new(),
        &[KEY_ID],
        config,
    )
    .unwrap();
    let first_bytes = first.canonical_bytes(config).unwrap();
    let first_descriptor =
        control_descriptor(first.source_state().revision, first_bytes.len() as u64, 72);
    let first_head = initial
        .install_catalog_entry(&first, first_descriptor.clone(), &[KEY_ID], config)
        .unwrap();
    let second = AuthenticatedCatalogEntry::from_publication(
        DATABASE_ID,
        DOMAIN,
        snapshot.clone(),
        first_head.state(),
        reference(first_head.state(), 9, 73),
        Some(first.parent(first_descriptor.clone()).unwrap()),
        Vec::new(),
        &[KEY_ID],
        config,
    )
    .unwrap();
    let second_bytes = second.canonical_bytes(config).unwrap();
    let second_descriptor = control_descriptor(
        second.source_state().revision,
        second_bytes.len() as u64,
        74,
    );
    let head = first_head
        .install_catalog_entry(&second, second_descriptor.clone(), &[KEY_ID], config)
        .unwrap();
    let reclaimed = head
        .reclaim_catalog_prefix(
            &second,
            &second_descriptor,
            1,
            second_descriptor.binding().physical_bytes,
            7,
            Digest::blake3(b"retention-state-proof"),
            Digest::blake3(b"previous-source-file"),
            &[KEY_ID],
            config,
        )
        .unwrap();
    assert_eq!(reclaimed.retained_through(), 7);
    assert_eq!(reclaimed.catalog_entries(), 1);
    let (tip, entry_digest, chain_digest) = reclaimed.reclamation_prefix_tip().unwrap().unwrap();
    assert_eq!(tip, &first_descriptor);
    assert_eq!(entry_digest, first.entry_digest());
    assert_eq!(chain_digest, first.chain_digest());
    reclaimed
        .require_catalog_root(
            second.previous_descriptor(),
            Some(second.previous_entry_digest()),
            Some(second.previous_chain_digest()),
            Some(&second),
        )
        .unwrap();
    let bytes = reclaimed.canonical_bytes(config).unwrap();
    assert_eq!(
        EncryptedSourceHead::decode_canonical(
            &bytes,
            DATABASE_ID,
            DOMAIN,
            &snapshot,
            &[KEY_ID],
            config,
        )
        .unwrap(),
        reclaimed
    );

    let mut weak_ack = reclaimed.clone();
    weak_ack
        .body
        .catalog_root_boundary
        .as_mut()
        .unwrap()
        .reclamation
        .as_mut()
        .unwrap()
        .acknowledgement_floor = 6;
    weak_ack.body_digest = Digest::blake3(&encode(&weak_ack.body).unwrap());
    assert!(
        weak_ack
            .validate(DATABASE_ID, DOMAIN, &snapshot, &[KEY_ID], config, false)
            .is_err()
    );

    let mut missing_predecessor = reclaimed;
    missing_predecessor
        .body
        .catalog_root_boundary
        .as_mut()
        .unwrap()
        .predecessor = None;
    missing_predecessor.body_digest = Digest::blake3(&encode(&missing_predecessor.body).unwrap());
    assert!(
        missing_predecessor
            .validate(DATABASE_ID, DOMAIN, &snapshot, &[KEY_ID], config, false)
            .is_err()
    );
}

#[test]
fn wrong_context_fork_and_noncanonical_control_fail_closed() {
    let config = EncryptedReplicationConfig::default();
    let snapshot = Digest::blake3(b"hook-trust-snapshot");
    let initial_state = ReplicationSourceState::from_seed(seed()).unwrap();
    let initial = EncryptedSourceHead::from_seed(
        DATABASE_ID,
        DOMAIN,
        snapshot.clone(),
        initial_state.clone(),
        config,
    )
    .unwrap();
    let first = AuthenticatedCatalogEntry::from_publication(
        DATABASE_ID,
        DOMAIN,
        snapshot.clone(),
        &initial_state,
        reference(&initial_state, 6, 61),
        None,
        Vec::new(),
        &[KEY_ID],
        config,
    )
    .unwrap();
    let first_bytes = first.canonical_bytes(config).unwrap();
    let descriptor =
        control_descriptor(first.source_state().revision, first_bytes.len() as u64, 62);
    let head = initial
        .install_catalog_entry(&first, descriptor, &[KEY_ID], config)
        .unwrap();
    assert!(
        EncryptedSourceHead::decode_canonical(
            &head.canonical_bytes(config).unwrap(),
            [99; 16],
            DOMAIN,
            &snapshot,
            &[KEY_ID],
            config,
        )
        .is_err()
    );

    let mut noncanonical = first_bytes;
    noncanonical.push(b'\n');
    assert!(
        AuthenticatedCatalogEntry::decode_canonical(
            &noncanonical,
            DATABASE_ID,
            DOMAIN,
            &[KEY_ID],
            config,
        )
        .is_err()
    );

    let fork = AuthenticatedCatalogEntry::from_publication(
        DATABASE_ID,
        DOMAIN,
        Digest::blake3(b"hook-trust-snapshot"),
        first.source_state(),
        reference(first.source_state(), 7, 63),
        None,
        Vec::new(),
        &[KEY_ID],
        config,
    );
    assert!(fork.is_err());
}

#[test]
fn retention_and_tail_backup_anchor_are_canonical_and_source_bound() {
    let config = EncryptedReplicationConfig::default();
    let snapshot = Digest::blake3(b"hook-trust-snapshot");
    let initial_state = ReplicationSourceState::from_seed(seed()).unwrap();
    let initial = EncryptedSourceHead::from_seed(
        DATABASE_ID,
        DOMAIN,
        snapshot.clone(),
        initial_state.clone(),
        config,
    )
    .unwrap();
    let entry = AuthenticatedCatalogEntry::from_publication(
        DATABASE_ID,
        DOMAIN,
        snapshot.clone(),
        &initial_state,
        reference(&initial_state, 7, 71),
        None,
        Vec::new(),
        &[KEY_ID],
        config,
    )
    .unwrap();
    let entry_bytes = entry.canonical_bytes(config).unwrap();
    let descriptor =
        control_descriptor(entry.source_state().revision, entry_bytes.len() as u64, 72);
    let source = initial
        .install_catalog_entry(&entry, descriptor, &[KEY_ID], config)
        .unwrap();
    let retention =
        EncryptedRetentionHead::initialize(DATABASE_ID, DOMAIN, &source, config).unwrap();
    let retention_bytes = retention.canonical_bytes(config).unwrap();
    assert_eq!(
        EncryptedRetentionHead::decode_canonical(
            &retention_bytes,
            DATABASE_ID,
            DOMAIN,
            &source,
            config,
        )
        .unwrap(),
        retention
    );
    assert!(retention.state().replicas.is_empty());

    let directory = format!("packages/{}", entry.reference().directory_name());
    let package_files = [
        ("LOCATOR", b"locator".as_slice()),
        ("PHYSICAL-MANIFEST.enc", b"manifest".as_slice()),
        ("PAYLOAD.enc", b"payload".as_slice()),
    ]
    .into_iter()
    .map(|(name, bytes)| {
        BackupFileBinding::new(
            format!("{directory}/{name}"),
            bytes.len() as u64,
            Digest::blake3(bytes),
        )
        .unwrap()
    })
    .collect();
    let source_file = BackupFileBinding::new(
        "SOURCE.head.enc".into(),
        101,
        Digest::blake3(b"source-head-file"),
    )
    .unwrap();
    let retention_file = BackupFileBinding::new(
        "RETENTION.head.enc".into(),
        102,
        Digest::blake3(b"retention-head-file"),
    )
    .unwrap();
    let catalog_file = BackupFileBinding::new(
        format!(
            "catalog/c-{}-{}.enc",
            entry.source_state().revision,
            entry.entry_digest().value
        ),
        103,
        Digest::blake3(b"catalog-file"),
    )
    .unwrap();
    let key_policy = Digest::blake3(b"key-policy");
    let anchor = EncryptedBackupAnchor::new(
        DATABASE_ID,
        DOMAIN,
        snapshot.clone(),
        key_policy.clone(),
        &source,
        source_file,
        Some((&retention, retention_file)),
        Some((&entry, catalog_file)),
        BackupAvailabilityMode::TailOnly,
        package_files,
        &[KEY_ID],
        config,
    )
    .unwrap();
    let bytes = anchor.canonical_bytes(config).unwrap();
    let decoded = EncryptedBackupAnchor::decode_canonical(
        &bytes,
        DATABASE_ID,
        DOMAIN,
        &source,
        Some(&retention),
        &snapshot,
        &key_policy,
        &[KEY_ID],
        config,
    )
    .unwrap();
    assert_eq!(decoded, anchor);
    assert_eq!(decoded.body.available_after, 5);
    assert_eq!(decoded.body.total_files, 6);
    assert_eq!(decoded.body_digest(), anchor.body_digest());
    assert!(
        EncryptedBackupAnchor::decode_canonical(
            &bytes,
            DATABASE_ID,
            DOMAIN,
            &source,
            Some(&retention),
            &snapshot,
            &Digest::blake3(b"different-key-policy"),
            &[KEY_ID],
            config,
        )
        .is_err()
    );
    assert!(
        EncryptedBackupAnchor::decode_canonical(
            &bytes,
            [99; 16],
            DOMAIN,
            &source,
            Some(&retention),
            &snapshot,
            &key_policy,
            &[KEY_ID],
            config,
        )
        .is_err()
    );
}
