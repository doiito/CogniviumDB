use super::*;

fn seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("lineage-1").unwrap(),
        source_id: SourceId::parse("primary-a").unwrap(),
        term: 7,
        base_commit_seq: 10,
        backup_manifest_digest: Digest::blake3(b"backup"),
    }
}

fn batch(state: &ReplicationReceiverState, first: u64, last: u64) -> ReplicationBatch {
    let record_count = last - first + 1;
    let mut value = ReplicationBatch {
        format_version: REPLICATION_FORMAT_VERSION,
        lineage_id: state.seed.lineage_id.clone(),
        source_id: state.source_id.clone(),
        term: state.term,
        seed_digest: state.seed.canonical_digest(),
        first_commit_seq: first,
        last_commit_seq: last,
        record_count,
        previous_package_digest: state.last_package_digest.clone(),
        payload_bytes: 64,
        payload_digest: Digest::blake3(b"payload"),
        pages: vec![ReplicationPage {
            ordinal: 0,
            first_commit_seq: first,
            last_commit_seq: last,
            encoded_offset: 0,
            encoded_bytes: 64,
            decoded_bytes: 64,
            codec: ReplicationCodec::Raw,
            decoded_crc32: 42,
        }],
        package_digest: Digest::blake3(b"placeholder"),
    };
    value.package_digest = value.canonical_digest();
    value
}

#[test]
fn identity_and_digest_are_deterministic_and_field_bound() {
    assert!(LineageId::parse("").is_err());
    assert!(SourceId::parse("bad/source").is_err());
    let seed = seed();
    seed.validate().unwrap();
    let first = seed.canonical_digest();
    assert_eq!(first, seed.canonical_digest());
    let mut changed = seed.clone();
    changed.term += 1;
    assert_ne!(first, changed.canonical_digest());
}

#[test]
fn receiver_accepts_only_contiguous_chained_idempotent_batches() {
    let mut state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let first = batch(&state, 11, 13);
    assert_eq!(state.install(&first).unwrap(), BatchAdmission::Install);
    assert_eq!(
        state.install(&first).unwrap(),
        BatchAdmission::AlreadyInstalled
    );
    let second = batch(&state, 14, 14);
    assert_eq!(state.install(&second).unwrap(), BatchAdmission::Install);
    assert_eq!(state.installed_head, 14);
}

#[test]
fn receiver_rejects_gap_overlap_chain_source_seed_and_term_changes() {
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let valid = batch(&state, 11, 12);
    for mutation in 0..7 {
        let mut changed = valid.clone();
        match mutation {
            0 => changed.first_commit_seq = 12,
            1 => changed.first_commit_seq = 9,
            2 => changed.previous_package_digest = Digest::blake3(b"other"),
            3 => changed.source_id = SourceId::parse("primary-b").unwrap(),
            4 => changed.lineage_id = LineageId::parse("lineage-2").unwrap(),
            5 => changed.term -= 1,
            6 => changed.term += 1,
            _ => unreachable!(),
        }
        if mutation <= 1 {
            changed.record_count = changed.last_commit_seq - changed.first_commit_seq + 1;
        }
        changed.package_digest = changed.canonical_digest();
        assert!(state.admit(&changed).is_err(), "mutation {mutation}");
    }
}

#[test]
fn page_and_package_shape_tampering_fails_closed() {
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let valid = batch(&state, 11, 12);
    valid.validate().unwrap();
    for mutation in 0..6 {
        let mut changed = valid.clone();
        match mutation {
            0 => changed.pages[0].ordinal = 1,
            1 => changed.pages[0].first_commit_seq = 12,
            2 => changed.pages[0].encoded_offset = 1,
            3 => changed.pages[0].encoded_bytes = 63,
            4 => changed.record_count = 1,
            5 => changed.payload_digest = Digest::blake3(b"tampered"),
            _ => unreachable!(),
        }
        assert!(changed.validate().is_err(), "mutation {mutation}");
    }
}

#[test]
fn page_limit_covers_the_complete_wal_record_domain() {
    let state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let mut valid = batch(&state, 11, 11);
    valid.payload_bytes = u64::from(MAX_REPLICATION_PAGE_BYTES);
    valid.pages[0].encoded_bytes = MAX_REPLICATION_PAGE_BYTES;
    valid.pages[0].decoded_bytes = MAX_REPLICATION_PAGE_BYTES;
    valid.package_digest = valid.canonical_digest();
    valid.validate().unwrap();

    valid.payload_bytes += 1;
    valid.pages[0].encoded_bytes += 1;
    valid.pages[0].decoded_bytes += 1;
    valid.package_digest = valid.canonical_digest();
    assert_eq!(valid.validate().unwrap_err().code, "INVALID_REPLICATION");
}

#[test]
fn term_transition_fences_exact_installed_state_and_changes_source() {
    let mut state = ReplicationReceiverState::from_seed(seed()).unwrap();
    let first = batch(&state, 11, 12);
    state.install(&first).unwrap();
    let transition = ReplicationTermTransition {
        lineage_id: state.seed.lineage_id.clone(),
        previous_source_id: state.source_id.clone(),
        next_source_id: SourceId::parse("primary-b").unwrap(),
        previous_term: state.term,
        next_term: state.term + 1,
        installed_head: state.installed_head,
        last_package_digest: state.last_package_digest.clone(),
        seed_digest: state.seed.canonical_digest(),
    };
    let mut stale = transition.clone();
    stale.installed_head -= 1;
    assert_eq!(
        state.advance_term(&stale).unwrap_err().code,
        "REPLICA_TERM_TRANSITION"
    );
    state.advance_term(&transition).unwrap();
    assert_eq!(state.term, 8);
    assert_eq!(state.source_id.as_str(), "primary-b");

    let next = batch(&state, 13, 13);
    assert_eq!(state.admit(&next).unwrap(), BatchAdmission::Install);
}
