use std::{
    fs::{self, OpenOptions},
    io::{Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use cognivium_common::{Deadline, Digest, SharedMemoryBudget};
use cognivium_integrity_tree::{AlgorithmKey, MINIMUM_LEAF_BYTES, TreeLimits};
use cognivium_replication_api::{LineageId, ReplicationReceiverState, ReplicationSeed, SourceId};
use cognivium_resource_governor::{DeviceIoGovernor, IoGovernorConfig};

use crate::FaultAction;
use crate::{
    GenerationBuildFile, GenerationIntegrityPolicy, GenerationIntegrityRuntime,
    LocalGenerationStore, LocalReceiverControl, RECEIVER_CONTROL_PATH, ScrubFaultController,
    ScrubFaultPoint,
};

use super::*;

const LOCK_PATH: &str = "database/LOCK";
const PAYLOAD_PATH: &str = "database/PAYLOAD.bin";

#[test]
fn progressive_scrub_resumes_exact_leaf_and_reloads_sidecar_once() {
    let fixture = Fixture::new();
    let config = one_leaf_config();
    let mut session = fixture.begin(config);

    assert!(session.run_batch(deadline()).unwrap().file_completed);
    assert!(session.run_batch(deadline()).unwrap().file_completed);
    let first = session.run_batch(deadline()).unwrap();
    assert_eq!(first.relative_path, PAYLOAD_PATH);
    assert_eq!((first.first_leaf, first.end_leaf), (Some(0), Some(1)));
    assert!(first.sidecar_bytes_opened > 0);
    assert!(!first.file_completed);

    let second = session.run_batch(deadline()).unwrap();
    assert_eq!((second.first_leaf, second.end_leaf), (Some(1), Some(2)));
    assert_eq!(second.sidecar_bytes_opened, 0);
    assert!(!second.file_completed);
    let persisted_revision = second.cursor_revision;
    drop(session);

    let mut resumed = fixture.begin(config);
    assert_eq!(resumed.cursor.revision, persisted_revision);
    assert_eq!(resumed.cursor.next_leaf, 2);
    let final_batch = resumed.run_batch(deadline()).unwrap();
    assert_eq!(
        (final_batch.first_leaf, final_batch.end_leaf),
        (Some(2), Some(3))
    );
    assert!(final_batch.sidecar_bytes_opened > 0);
    assert!(final_batch.file_completed);
    assert!(final_batch.cycle_completed);
    assert_eq!(final_batch.next_file_ordinal, 0);
    assert_eq!(final_batch.next_leaf, 0);
    assert_eq!(final_batch.completed_files, 0);
    assert_eq!(final_batch.verified_payload_bytes, 0);
    assert_eq!(resumed.cursor.cycle, 2);
    assert_eq!(
        resumed
            .cursor
            .last_completion
            .as_ref()
            .unwrap()
            .payload_bytes,
        fixture.current.manifest.total_bytes
    );
}

#[test]
fn corruption_in_future_leaf_does_not_advance_durable_cursor() {
    let fixture = Fixture::new();
    let mut session = fixture.begin(one_leaf_config());
    session.run_batch(deadline()).unwrap();
    session.run_batch(deadline()).unwrap();
    session.run_batch(deadline()).unwrap();
    let revision = session.cursor.revision;
    let next_leaf = session.cursor.next_leaf;

    let payload = fixture.current.path.join(PAYLOAD_PATH);
    let mut file = OpenOptions::new().write(true).open(payload).unwrap();
    file.seek(SeekFrom::Start(u64::from(MINIMUM_LEAF_BYTES)))
        .unwrap();
    file.write_all(b"corrupt-next-leaf").unwrap();
    file.sync_all().unwrap();

    let failure = session.run_batch(deadline()).unwrap_err();
    assert_eq!(failure.code, "REPLICATION_PACKAGE_CORRUPT");
    assert_eq!(session.cursor.revision, revision);
    assert_eq!(session.cursor.next_leaf, next_leaf);
    drop(session);

    let resumed = fixture.begin(one_leaf_config());
    assert_eq!(resumed.cursor.revision, revision);
    assert_eq!(resumed.cursor.next_leaf, next_leaf);
}

#[test]
fn oversized_flat_unit_is_rejected_before_payload_io_or_cursor_advance() {
    let fixture = Fixture::new();
    let mut session = fixture.begin(GenerationScrubConfig {
        maximum_payload_bytes_per_batch: 1,
        maximum_leaves_per_batch: 1,
        ..GenerationScrubConfig::default()
    });
    let before = fixture.governor.snapshot().unwrap();
    let revision = session.cursor.revision;

    let failure = session.run_batch(deadline()).unwrap_err();

    assert_eq!(failure.code, "REPLICA_SCRUB_FLAT_UNIT_TOO_LARGE");
    assert_eq!(session.cursor.revision, revision);
    let after = fixture.governor.snapshot().unwrap();
    let before_maintenance = &before.classes[&cognivium_resource_governor::IoClass::Maintenance];
    let after_maintenance = &after.classes[&cognivium_resource_governor::IoClass::Maintenance];
    assert_eq!(
        after_maintenance.data_admitted_total,
        before_maintenance.data_admitted_total
    );
    assert_eq!(
        after_maintenance.completed_bytes_total,
        before_maintenance.completed_bytes_total
    );
}

#[test]
fn expired_batch_deadline_rejects_before_io_or_cursor_advance() {
    let fixture = Fixture::new();
    let mut session = fixture.begin(one_leaf_config());
    let revision = session.cursor.revision;
    let before = fixture.governor.snapshot().unwrap();

    let failure = session
        .run_batch(Deadline::after(Duration::ZERO))
        .unwrap_err();

    assert_eq!(failure.code, "DEADLINE_EXCEEDED");
    assert_eq!(session.cursor.revision, revision);
    let after = fixture.governor.snapshot().unwrap();
    let before_maintenance = &before.classes[&cognivium_resource_governor::IoClass::Maintenance];
    let after_maintenance = &after.classes[&cognivium_resource_governor::IoClass::Maintenance];
    assert_eq!(
        after_maintenance.data_admitted_total,
        before_maintenance.data_admitted_total
    );
    assert_eq!(
        after_maintenance.metadata_admitted_total,
        before_maintenance.metadata_admitted_total
    );
}

#[test]
fn oversized_sidecar_is_rejected_before_sidecar_or_payload_io() {
    let fixture = Fixture::new();
    let payload_file = fixture
        .current
        .manifest
        .files
        .iter()
        .find(|file| file.relative_path == PAYLOAD_PATH)
        .unwrap();
    let sidecar_bytes = payload_file.merkle.as_ref().unwrap().sidecar_bytes;
    let mut session = fixture.begin(GenerationScrubConfig {
        maximum_payload_bytes_per_batch: u64::from(MINIMUM_LEAF_BYTES),
        maximum_leaves_per_batch: 1,
        maximum_sidecar_bytes_per_open: sidecar_bytes - 1,
        ..GenerationScrubConfig::default()
    });
    session.run_batch(deadline()).unwrap();
    session.run_batch(deadline()).unwrap();
    let revision = session.cursor.revision;
    let before = fixture.governor.snapshot().unwrap();

    let failure = session.run_batch(deadline()).unwrap_err();

    assert_eq!(failure.code, "REPLICA_SCRUB_SIDECAR_TOO_LARGE");
    assert_eq!(session.cursor.revision, revision);
    assert!(session.resident_tree.is_none());
    assert!(session.resident_payload.is_none());
    let after = fixture.governor.snapshot().unwrap();
    let before_maintenance = &before.classes[&cognivium_resource_governor::IoClass::Maintenance];
    let after_maintenance = &after.classes[&cognivium_resource_governor::IoClass::Maintenance];
    assert_eq!(
        after_maintenance.data_admitted_total,
        before_maintenance.data_admitted_total
    );
    assert_eq!(
        after_maintenance.completed_bytes_total,
        before_maintenance.completed_bytes_total
    );
}

#[test]
fn tampered_cursor_is_rejected_instead_of_restarted() {
    let fixture = Fixture::new();
    drop(fixture.begin(one_leaf_config()));
    fs::write(
        fixture.root.join("maintenance/scrub/SCRUB-CURSOR.json"),
        b"{}",
    )
    .unwrap();

    let failure = fixture
        .reader
        .begin_progressive_scrub(
            &fixture.current.manifest.generation_name().unwrap(),
            &fixture.current.manifest.generation_digest,
            one_leaf_config(),
            SharedMemoryBudget::new(1024 * 1024),
        )
        .unwrap_err();

    assert_eq!(failure.code, "REPLICATION_PACKAGE_CORRUPT");
}

#[test]
fn every_cursor_publication_boundary_recovers_after_error_or_unwind() {
    for action in [FaultAction::Error, FaultAction::Panic] {
        for point in ScrubFaultPoint::CURSOR_PUBLICATION {
            let controller = ScrubFaultController::default();
            let fixture = Fixture::new_with_faults(controller.clone());
            let mut session = fixture.begin(one_leaf_config());
            assert_eq!(session.cursor.revision, 1);
            controller.arm(point, 1, action).unwrap();

            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                session.run_batch(deadline())
            }));
            match action {
                FaultAction::Error => assert!(outcome.unwrap().is_err(), "{point:?}"),
                FaultAction::Panic => assert!(outcome.is_err(), "{point:?}"),
                FaultAction::Exit => unreachable!("exit is exercised by process probes"),
            }
            assert!(controller.was_triggered(), "{point:?} {action:?}");
            drop(session);

            let mut resumed = fixture.begin(one_leaf_config());
            let expected_revision = recovered_revision(point);
            assert_eq!(resumed.cursor.revision, expected_revision, "{point:?}");
            assert!(
                !fixture
                    .root
                    .join("maintenance/scrub/SCRUB-CURSOR.next")
                    .exists(),
                "{point:?}"
            );
            assert_eq!(
                resumed.run_batch(deadline()).unwrap().cursor_revision,
                expected_revision + 1,
                "{point:?}"
            );
            assert_eq!(
                fixture.governor.snapshot().unwrap().capacity.reserved_bytes,
                0
            );
        }
    }
}

#[test]
fn every_cursor_publication_boundary_recovers_after_process_exit() {
    for point in ScrubFaultPoint::CURSOR_PUBLICATION {
        let temporary = persistent_test_directory();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("generation_store::scrub::tests::progressive_scrub_cursor_exit_probe")
            .arg("--nocapture")
            .env("COGNIVIUM_SCRUB_CURSOR_EXIT_ROOT", temporary.path())
            .env(
                "COGNIVIUM_SCRUB_CURSOR_EXIT_POINT",
                serde_json::to_string(&point).unwrap(),
            )
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86), "{point:?}");

        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let runtime = integrity_runtime();
        let reader = Arc::new(
            LocalGenerationReader::open_with_integrity(
                temporary.path(),
                governor.clone(),
                test_config(),
                runtime,
            )
            .unwrap(),
        );
        let current = reader.current().unwrap().unwrap();
        let mut resumed = reader
            .begin_progressive_scrub(
                &current.manifest.generation_name().unwrap(),
                &current.manifest.generation_digest,
                one_leaf_config(),
                SharedMemoryBudget::new(1024 * 1024),
            )
            .unwrap();
        let expected_revision = recovered_revision(point);
        assert_eq!(resumed.cursor.revision, expected_revision, "{point:?}");
        assert!(
            !temporary
                .path()
                .join("maintenance/scrub/SCRUB-CURSOR.next")
                .exists(),
            "{point:?}"
        );
        assert_eq!(
            resumed.run_batch(deadline()).unwrap().cursor_revision,
            expected_revision + 1,
            "{point:?}"
        );
        assert_eq!(governor.snapshot().unwrap().capacity.reserved_bytes, 0);
    }
}

#[test]
fn progressive_scrub_cursor_exit_probe() {
    let Some(root) = std::env::var_os("COGNIVIUM_SCRUB_CURSOR_EXIT_ROOT") else {
        return;
    };
    let point: ScrubFaultPoint =
        serde_json::from_str(&std::env::var("COGNIVIUM_SCRUB_CURSOR_EXIT_POINT").unwrap()).unwrap();
    let controller = ScrubFaultController::default();
    let fixture = Fixture::initialize(PathBuf::from(root), None, Some(controller.clone()));
    let mut session = fixture.begin(one_leaf_config());
    assert_eq!(session.cursor.revision, 1);
    controller.arm(point, 1, FaultAction::Exit).unwrap();
    let result = session.run_batch(deadline());
    panic!("exit fault did not terminate the process: {result:?}");
}

fn recovered_revision(point: ScrubFaultPoint) -> u64 {
    if matches!(
        point,
        ScrubFaultPoint::CursorReplaced | ScrubFaultPoint::CursorDirectorySynced
    ) {
        2
    } else {
        1
    }
}

struct Fixture {
    _temporary: Option<tempfile::TempDir>,
    root: PathBuf,
    governor: DeviceIoGovernor,
    reader: Arc<LocalGenerationReader>,
    current: InstalledGeneration,
}

impl Fixture {
    fn new() -> Self {
        let temporary = persistent_test_directory();
        let root = temporary.path().to_path_buf();
        Self::initialize(root, Some(temporary), None)
    }

    fn new_with_faults(controller: ScrubFaultController) -> Self {
        let temporary = persistent_test_directory();
        let root = temporary.path().to_path_buf();
        Self::initialize(root, Some(temporary), Some(controller))
    }

    fn initialize(
        root: PathBuf,
        temporary: Option<tempfile::TempDir>,
        controller: Option<ScrubFaultController>,
    ) -> Self {
        let governor = DeviceIoGovernor::new(IoGovernorConfig::default()).unwrap();
        let config = test_config();
        let runtime = integrity_runtime();
        let mut store = LocalGenerationStore::initialize_with_integrity(
            &root,
            governor.clone(),
            config,
            runtime.clone(),
        )
        .unwrap();
        let mut staging = store.begin_staging().unwrap();
        fs::create_dir(staging.database_path()).unwrap();
        fs::write(staging.path().join(LOCK_PATH), b"").unwrap();
        let state = ReplicationReceiverState::from_seed(seed()).unwrap();
        let receiver = LocalReceiverControl::initialize(
            staging.path(),
            governor.clone(),
            config,
            SharedMemoryBudget::new(1024 * 1024),
            state.clone(),
        )
        .unwrap();
        let receiver_file = receiver.backup_file().unwrap();
        drop(receiver);
        let payload = deterministic_payload();
        fs::write(staging.path().join(PAYLOAD_PATH), &payload).unwrap();
        let files = vec![
            GenerationBuildFile::new(
                RECEIVER_CONTROL_PATH,
                receiver_file.integrity.bytes,
                Some(receiver_file.integrity.digest),
            )
            .unwrap(),
            GenerationBuildFile::new(LOCK_PATH, 0, None).unwrap(),
            GenerationBuildFile::new(PAYLOAD_PATH, payload.len() as u64, None).unwrap(),
        ];
        let policy = GenerationIntegrityPolicy::merkle_v1(
            AlgorithmKey::blake3_binary_v1(),
            MINIMUM_LEAF_BYTES,
            Vec::new(),
            u64::from(MINIMUM_LEAF_BYTES),
            u64::MAX,
        )
        .unwrap();
        let (manifest, _) = store
            .prepare_v2_manifest(&mut staging, None, state, files, policy)
            .unwrap();
        let current = store.publish(staging, &manifest).unwrap();
        drop(store);
        let reader = Arc::new(
            match controller {
                Some(controller) => LocalGenerationReader::open_with_integrity_and_scrub_faults(
                    &root,
                    governor.clone(),
                    config,
                    runtime,
                    controller,
                ),
                None => LocalGenerationReader::open_with_integrity(
                    &root,
                    governor.clone(),
                    config,
                    runtime,
                ),
            }
            .unwrap(),
        );
        assert_eq!(
            reader
                .current()
                .unwrap()
                .unwrap()
                .manifest
                .generation_digest,
            current.manifest.generation_digest
        );
        Self {
            _temporary: temporary,
            root,
            governor,
            reader,
            current,
        }
    }

    fn begin(&self, config: GenerationScrubConfig) -> GenerationScrubSession {
        self.reader
            .begin_progressive_scrub(
                &self.current.manifest.generation_name().unwrap(),
                &self.current.manifest.generation_digest,
                config,
                SharedMemoryBudget::new(1024 * 1024),
            )
            .unwrap()
    }
}

fn integrity_runtime() -> GenerationIntegrityRuntime {
    GenerationIntegrityRuntime::with_builtins(
        SharedMemoryBudget::new(8 * 1024 * 1024),
        TreeLimits::default(),
    )
    .unwrap()
}

fn one_leaf_config() -> GenerationScrubConfig {
    GenerationScrubConfig {
        maximum_payload_bytes_per_batch: u64::from(MINIMUM_LEAF_BYTES),
        maximum_leaves_per_batch: 1,
        ..GenerationScrubConfig::default()
    }
}

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(30))
}

fn deterministic_payload() -> Vec<u8> {
    let mut bytes = vec![0_u8; MINIMUM_LEAF_BYTES as usize * 2 + 17];
    let mut state = 0x6a1d_f07c_93e8_42b5_u64;
    for chunk in bytes.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_be_bytes()[..chunk.len()]);
    }
    bytes
}

fn seed() -> ReplicationSeed {
    ReplicationSeed {
        lineage_id: LineageId::parse("progressive-scrub-lineage").unwrap(),
        source_id: SourceId::parse("progressive-scrub-source").unwrap(),
        term: 1,
        base_commit_seq: 91,
        backup_manifest_digest: Digest::blake3(b"progressive-scrub-seed"),
    }
}

fn test_config() -> crate::LocalReplicationConfig {
    crate::LocalReplicationConfig {
        capacity_emergency_reserve_bytes: 0,
        ..crate::LocalReplicationConfig::default()
    }
}

fn persistent_test_directory() -> tempfile::TempDir {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("target-test-data");
    fs::create_dir_all(&root).unwrap();
    tempfile::tempdir_in(root).unwrap()
}
