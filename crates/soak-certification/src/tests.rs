use std::fs;

use tempfile::tempdir;

use crate::{
    Architecture, CertificationDecision, CertificationTier, ControlLimits, Coverage,
    CoverageMinimums, OperationCounts, ResourceObservation, SoakEvent, SoakPlan, SoakStore,
};

fn plan(tier: CertificationTier) -> SoakPlan {
    let max_events = 16;
    let required = tier.required_active_ns();
    SoakPlan {
        run_id: [7; 16],
        revision: {
            let mut value = [0; 32];
            value[..20].fill(0x11);
            value
        },
        revision_bytes: 20,
        dirty: false,
        architecture: Architecture::current().unwrap_or(Architecture::X86_64),
        tier,
        seed: 99,
        window_target_ns: required.max(1),
        max_window_gap_ns: required.max(1),
        min_windows: 1,
        expected_formats_digest: [3; 32],
        limits: ControlLimits {
            max_events,
            max_attempts_per_event: 3,
            max_control_bytes: max_events * 640 + 576,
            max_diagnostic_bytes: 1_024,
        },
        coverage: if tier == CertificationTier::Smoke {
            CoverageMinimums::default()
        } else {
            CoverageMinimums {
                ingest: 1,
                query: 1,
                historical_query: 1,
                graph_query: 1,
                memory_operation: 1,
                checkpoint: 1,
                verify: 1,
                backup: 1,
                restore: 1,
                index_operation: 1,
                process_restart: 1,
                fault_recovery: 1,
            }
        },
    }
}

fn counts(all: bool) -> OperationCounts {
    if all {
        OperationCounts {
            ingest: 1,
            query: 1,
            historical_query: 1,
            graph_query: 1,
            memory_operation: 1,
            checkpoint: 1,
            verify: 1,
            backup: 1,
            restore: 1,
            index_operation: 1,
            process_restart: 1,
            fault_recovery: 1,
        }
    } else {
        OperationCounts {
            ingest: 3,
            query: 5,
            verify: 1,
            ..OperationCounts::default()
        }
    }
}

fn event(
    plan: &SoakPlan,
    sequence: u64,
    previous: [u8; 32],
    head_before: u64,
    all_counts: bool,
) -> SoakEvent {
    let operations = counts(all_counts);
    SoakEvent {
        run_id: plan.run_id,
        plan_digest: plan.digest().unwrap(),
        sequence,
        previous_event_digest: previous,
        attempt: 1,
        database_head_before: head_before,
        database_head_after: head_before + 10,
        started_unix_ms: 1_700_000_000_000 + sequence * 1_000,
        finished_unix_ms: 1_700_000_000_500 + sequence * 1_000,
        active_ns: plan.tier.required_active_ns().max(500_000_000),
        preceding_gap_ns: 0,
        operations,
        resources: ResourceObservation {
            peak_rss_bytes: 10_000 + sequence,
            database_bytes: 20_000 + sequence,
            control_bytes: 1_000 + sequence,
            maintenance_debt_bytes: 100 + sequence,
            physical_read_bytes: 1_000,
            physical_write_bytes: 2_000,
            ..ResourceObservation::default()
        },
        coverage: Coverage::from_counts(operations),
        oracle_digest: [4; 32],
        metrics_digest: [5; 32],
        database_identity_digest: [6; 32],
    }
}

#[test]
fn plan_and_event_wire_round_trip_and_reject_corruption() {
    let plan = plan(CertificationTier::Smoke);
    let encoded_plan = plan.encode().unwrap();
    assert_eq!(SoakPlan::decode(&encoded_plan).unwrap(), plan);
    let mut corrupt_plan = encoded_plan;
    corrupt_plan[200] ^= 1;
    assert_eq!(
        SoakPlan::decode(&corrupt_plan).unwrap_err().code,
        "SOAK_CORRUPT"
    );

    let event = event(&plan, 0, [0; 32], 42, false);
    let encoded_event = event.encode(&plan).unwrap();
    assert_eq!(
        SoakEvent::decode(&plan, &encoded_event).unwrap().event(),
        &event
    );
    let mut corrupt_event = encoded_event;
    corrupt_event[300] ^= 1;
    assert_eq!(
        SoakEvent::decode(&plan, &corrupt_event).unwrap_err().code,
        "SOAK_CORRUPT"
    );
}

#[test]
fn wire_is_a_fixed_cross_architecture_golden() {
    let plan = plan(CertificationTier::Smoke);
    let encoded_plan = plan.encode().unwrap();
    let encoded_event = event(&plan, 0, [0; 32], 42, false).encode(&plan).unwrap();
    assert_eq!(encoded_plan.len(), 512);
    assert_eq!(encoded_event.len(), 640);
    assert_eq!(
        *blake3::hash(&encoded_plan).as_bytes(),
        [
            248, 72, 253, 62, 76, 65, 74, 65, 11, 161, 104, 154, 37, 60, 123, 134, 166, 137, 144,
            124, 240, 52, 152, 106, 111, 143, 104, 246, 88, 251, 115, 43,
        ]
    );
    assert_eq!(
        *blake3::hash(&encoded_event).as_bytes(),
        [
            241, 75, 69, 17, 172, 131, 30, 251, 219, 100, 60, 125, 222, 138, 124, 245, 188, 197,
            73, 252, 93, 146, 44, 126, 162, 119, 190, 240, 249, 209, 171, 49,
        ]
    );
}

#[test]
fn wire_rejects_unknown_versions_lengths_and_reserved_bytes() {
    let plan = plan(CertificationTier::Smoke);
    let encoded = plan.encode().unwrap();
    assert_eq!(
        SoakPlan::decode(&encoded[..encoded.len() - 1])
            .unwrap_err()
            .code,
        "SOAK_CORRUPT"
    );
    let mut trailing = encoded.clone();
    trailing.push(0);
    assert_eq!(
        SoakPlan::decode(&trailing).unwrap_err().code,
        "SOAK_CORRUPT"
    );
    let mut unknown = encoded.clone();
    unknown[8..10].copy_from_slice(&2_u16.to_le_bytes());
    assert_eq!(SoakPlan::decode(&unknown).unwrap_err().code, "SOAK_CORRUPT");
    let mut reserved = encoded;
    reserved[100] = 1;
    assert_eq!(
        SoakPlan::decode(&reserved).unwrap_err().code,
        "SOAK_CORRUPT"
    );
}

#[test]
fn revision_parser_is_canonical() {
    let revision = "ab".repeat(20);
    let (bytes, length) = SoakPlan::parse_revision(&revision).unwrap();
    assert_eq!(length, 20);
    assert_eq!(&bytes[..20], &[0xab; 20]);
    assert_eq!(
        SoakPlan::parse_revision(&revision.to_uppercase())
            .unwrap_err()
            .code,
        "SOAK_INVALID"
    );
}

#[test]
fn durable_append_reopen_and_idempotent_retry() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let plan = plan(CertificationTier::Smoke);
    let first = event(&plan, 0, [0; 32], 100, false);
    let first_digest;
    {
        let mut store = SoakStore::initialize(&root, plan.clone()).unwrap();
        let verified = store.append(&first).unwrap();
        first_digest = verified.digest();
        assert_eq!(store.append(&first).unwrap().digest(), first_digest);
        let second = event(&plan, 1, first_digest, 110, false);
        store.append(&second).unwrap();
        assert_eq!(store.event_count(), 2);
        let aggregate = store.aggregate().unwrap();
        assert_eq!(aggregate.operations.ingest, 6);
        assert_eq!(aggregate.operations.query, 10);
        assert_eq!(aggregate.final_database_head, 120);
        assert_eq!(aggregate.decision, CertificationDecision::SmokeOnly);
    }
    let store = SoakStore::open(&root).unwrap();
    assert_eq!(store.event_count(), 2);
    assert_eq!(store.last_database_head(), Some(120));
    assert_ne!(store.previous_event_digest(), first_digest);
}

#[test]
fn store_rejects_a_second_writer() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let first = SoakStore::initialize(&root, plan(CertificationTier::Smoke)).unwrap();
    let error = SoakStore::open(&root).unwrap_err();
    assert_eq!(error.code, "SOAK_CONFLICT");
    drop(first);
    SoakStore::open(&root).unwrap();
}

#[test]
fn startup_publishes_a_complete_pending_tail() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let plan = plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan.clone()).unwrap());
    let pending = root.join("events/.00000000000000000000.pending");
    fs::write(
        &pending,
        event(&plan, 0, [0; 32], 9, false).encode(&plan).unwrap(),
    )
    .unwrap();

    let store = SoakStore::open(&root).unwrap();
    assert_eq!(store.event_count(), 1);
    assert!(!pending.exists());
    assert!(root.join("events/00000000000000000000.event").exists());
}

#[test]
fn startup_removes_a_matching_post_publish_pending_tail() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let plan = plan(CertificationTier::Smoke);
    let mut store = SoakStore::initialize(&root, plan.clone()).unwrap();
    let event = event(&plan, 0, [0; 32], 9, false);
    store.append(&event).unwrap();
    drop(store);
    let final_path = root.join("events/00000000000000000000.event");
    let pending = root.join("events/.00000000000000000000.pending");
    fs::hard_link(&final_path, &pending).unwrap();

    let store = SoakStore::open(&root).unwrap();
    assert_eq!(store.event_count(), 1);
    assert!(!pending.exists());
}

#[test]
fn corrupt_pending_is_fail_closed_and_preserved() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let plan = plan(CertificationTier::Smoke);
    drop(SoakStore::initialize(&root, plan.clone()).unwrap());
    let pending = root.join("events/.00000000000000000000.pending");
    let mut bytes = event(&plan, 0, [0; 32], 9, false).encode(&plan).unwrap();
    bytes[300] ^= 1;
    fs::write(&pending, bytes).unwrap();

    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
    assert!(pending.exists());
    assert!(!root.join("events/00000000000000000000.event").exists());
}

#[test]
fn unknown_namespace_entry_is_fail_closed() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    drop(SoakStore::initialize(&root, plan(CertificationTier::Smoke)).unwrap());
    fs::write(root.join("unexpected"), b"operator data").unwrap();
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
    assert_eq!(fs::read(root.join("unexpected")).unwrap(), b"operator data");
}

#[test]
fn non_smoke_tier_requires_and_aggregates_full_coverage() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let plan = plan(CertificationTier::Initial24h);
    let mut store = SoakStore::initialize(&root, plan.clone()).unwrap();
    store
        .append(&event(&plan, 0, [0; 32], 1_000, true))
        .unwrap();
    assert_eq!(
        store.aggregate().unwrap().decision,
        CertificationDecision::Eligible
    );
}

#[test]
fn event_chain_and_plan_limits_are_enforced() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    let plan = plan(CertificationTier::Smoke);
    let mut store = SoakStore::initialize(&root, plan.clone()).unwrap();
    let wrong_sequence = event(&plan, 1, [7; 32], 0, false);
    assert_eq!(
        store.append(&wrong_sequence).unwrap_err().code,
        "SOAK_CONFLICT"
    );

    let mut insufficient = plan;
    insufficient.limits.max_control_bytes -= 1;
    assert_eq!(insufficient.validate().unwrap_err().code, "SOAK_LIMIT");
}

#[cfg(unix)]
#[test]
fn symlink_in_events_namespace_is_rejected() {
    use std::os::unix::fs::symlink;

    let temporary = tempdir().unwrap();
    let root = temporary.path().join("soak");
    drop(SoakStore::initialize(&root, plan(CertificationTier::Smoke)).unwrap());
    symlink(
        root.join("PLAN.bin"),
        root.join("events/00000000000000000000.event"),
    )
    .unwrap();
    assert_eq!(SoakStore::open(&root).unwrap_err().code, "SOAK_CORRUPT");
}
