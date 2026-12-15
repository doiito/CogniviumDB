use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use cognivium_envelope_crypto::{
    GeneratedDataKey, KMS_CONTEXT_BYTES, KeyProvider, KeyProviderError, ObjectKind,
};
use zeroize::Zeroizing;

use super::*;
use crate::{
    DuplicatePolicy, FaultAction, FaultController, ScratchLimits, SortPolicy, SourceShape,
};

const MARKER: &str = "review-observation-plaintext";
const KEY_ID: &str = "local-test-key";

#[derive(Default)]
struct Provider {
    generates: AtomicUsize,
    decrypts: AtomicUsize,
    deny_generate: AtomicBool,
    deny_decrypt: AtomicBool,
}

impl KeyProvider for Provider {
    fn generate_data_key(
        &self,
        key_id: &str,
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<GeneratedDataKey, KeyProviderError> {
        self.generates.fetch_add(1, Ordering::Relaxed);
        assert_eq!(key_id, KEY_ID);
        assert_eq!(context[64], ObjectKind::Scratch as u8);
        assert_eq!(context[8..24], [1; 16]);
        assert_eq!(context[24..40], [2; 16]);
        assert_eq!(context[56..64], 42u64.to_le_bytes());
        if self.deny_generate.load(Ordering::Relaxed) {
            return Err(KeyProviderError::AccessDenied);
        }
        GeneratedDataKey::new(
            KEY_ID.into(),
            context.to_vec(),
            Zeroizing::new(*blake3::hash(context).as_bytes()),
        )
    }

    fn decrypt_data_key(
        &self,
        key_id: &str,
        wrapped: &[u8],
        context: &[u8; KMS_CONTEXT_BYTES],
    ) -> std::result::Result<Zeroizing<[u8; 32]>, KeyProviderError> {
        self.decrypts.fetch_add(1, Ordering::Relaxed);
        assert_eq!(key_id, KEY_ID);
        assert_eq!(context, wrapped);
        if self.deny_decrypt.load(Ordering::Relaxed) {
            return Err(KeyProviderError::AccessDenied);
        }
        Ok(Zeroizing::new(*blake3::hash(context).as_bytes()))
    }
}

struct Fixture {
    scratch: ScratchRoot,
    memory: SharedMemoryBudget,
    runtime: PageCodecRuntime,
    provider: Arc<Provider>,
    encryption: ScratchEncryption,
    _directory: Option<tempfile::TempDir>,
}

impl Fixture {
    fn new(faults: FaultController) -> Self {
        let directory = tempfile::tempdir_in(std::env::current_dir().unwrap()).unwrap();
        let mut fixture = Self::open(directory.path(), faults);
        fixture._directory = Some(directory);
        fixture
    }

    fn open(path: &std::path::Path, faults: FaultController) -> Self {
        let governor = DeviceIoGovernor::new(Default::default()).unwrap();
        let scratch = ScratchRoot::open_with_fault_controller(
            path,
            governor,
            ScratchLimits::default(),
            faults,
        )
        .unwrap();
        let memory = SharedMemoryBudget::new(64 * 1024 * 1024);
        let provider = Arc::new(Provider::default());
        let encryption =
            ScratchEncryption::new(provider.clone(), KEY_ID, [1; 16], [2; 16], 42).unwrap();
        Self {
            scratch,
            memory,
            runtime: PageCodecRuntime::with_builtins(SharedMemoryBudget::new(64 * 1024 * 1024))
                .unwrap(),
            provider,
            encryption,
            _directory: None,
        }
    }

    fn admission(&self, plan: SortPlan) -> ExternalSortRuntimeAdmission<'_> {
        ExternalSortRuntimeAdmission::new(
            ExternalSortAdmissionPlan::build(plan, Some(&self.runtime)).unwrap(),
            &self.runtime,
        )
        .unwrap()
    }

    fn create(&self, plan: SortPlan) -> ExternalSorter {
        ExternalSorter::create_encrypted_with_runtime(
            &self.scratch,
            self.admission(plan),
            &self.memory,
            0,
            self.encryption.clone(),
            deadline(),
        )
        .unwrap()
    }

    fn sort(&self, plan: SortPlan, input: &[SortRecord]) -> SortedOutput {
        let mut sorter = self.create(plan);
        for record in input {
            sorter.push(record.clone()).unwrap();
        }
        sorter.finish().unwrap()
    }

    fn assert_clean(&self) {
        assert!(fs::read_dir(self.scratch.root()).unwrap().next().is_none());
        assert_eq!(self.memory.usage().used, 0);
    }
}

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(30))
}

fn records(count: u8, repeats: usize) -> (Vec<SortRecord>, SortPlan) {
    let value = MARKER.repeat(repeats).into_bytes();
    let plan = SortPlan::build(
        SourceShape {
            records: u64::from(count),
            key_bytes: u64::from(count),
            value_bytes: u64::from(count) * value.len() as u64,
            maximum_key_bytes: 1,
            maximum_value_bytes: value.len() as u32,
        },
        SortPolicy {
            maximum_records_per_run: 2,
            fan_in: 2,
            duplicate_policy: DuplicatePolicy::Reject,
            ..SortPolicy::default()
        },
    )
    .unwrap();
    let records = (0..count)
        .rev()
        .map(|key| SortRecord {
            key: vec![key],
            value: value.clone(),
        })
        .collect();
    (records, plan)
}

fn assert_ciphertext(path: &std::path::Path) {
    let mut count = 0;
    for entry in fs::read_dir(path).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "cgs") {
            let data = fs::read(path).unwrap();
            assert!(data.starts_with(b"CGVIMM01"));
            assert!(
                !data
                    .windows(MARKER.len())
                    .any(|bytes| bytes == MARKER.as_bytes())
            );
            count += 1;
        }
    }
    assert!(count > 0);
}

#[test]
fn multi_run_pipeline_keeps_all_runs_encrypted_and_reads_owned_output() {
    let fixture = Fixture::new(FaultController::default());
    let (input, plan) = records(18, 290);
    let mut sorter = fixture.create(plan);
    let telemetry = sorter.io_telemetry();
    for record in &input {
        sorter.push(record.clone()).unwrap();
    }
    let path = sorter.workspace.directory.clone();
    assert_ciphertext(&path);
    let output = sorter.finish().unwrap();
    assert_ciphertext(&path);
    let mut first = Vec::new();
    output
        .visit(deadline(), &mut |batch| {
            first.extend_from_slice(batch);
            Ok(true)
        })
        .unwrap();
    assert_eq!(first, input.iter().rev().cloned().collect::<Vec<_>>());

    let output = output
        .transform_with_runtime(
            &fixture.scratch,
            fixture.admission(plan),
            &fixture.memory,
            0,
            deadline(),
            &mut |record: &SortRecord, sink: &mut TransformSink<'_>| {
                let mut record = record.clone();
                record.value[0] = record.key[0];
                record.key[0] = 17 - record.key[0];
                sink.push(record)
            },
        )
        .unwrap();
    assert_eq!(output.workspace.directory, path);
    assert_ciphertext(&path);
    let mut cursor = output.into_iter(deadline()).unwrap();
    let actual = cursor.by_ref().collect::<Result<Vec<_>>>().unwrap();
    assert_eq!(actual.len(), first.len());
    for (row, original) in actual.iter().zip(&first) {
        assert_eq!(row.key, original.key);
        let mut expected_value = original.value.clone();
        expected_value[0] = 17 - row.key[0];
        assert_eq!(row.value, expected_value);
    }
    drop(cursor);
    fixture.assert_clean();
    let io = telemetry.snapshot().unwrap();
    assert!(io.runs_created > u64::from(plan.initial_runs) * 2);
    assert_eq!(io.runs_created, io.runs_verified);
    assert_eq!(io.runs_removed + 1, io.runs_created);
    assert_eq!(
        io.runs_created as usize,
        fixture.provider.generates.load(Ordering::Relaxed)
    );
    assert!(fixture.provider.decrypts.load(Ordering::Relaxed) > io.runs_created as usize);
    let physical = fixture.encryption.maximum_scratch_bytes(plan).unwrap();
    assert!(physical > plan.maximum_scratch_bytes);
    assert!(io.peak_live_run_bytes <= 2 * physical);
    assert!(io.data_read_bytes > io.data_write_bytes);
    assert_eq!(io.workspace_parent_syncs_completed, 1);
}

#[test]
fn shared_encrypted_readers_hold_bounded_independent_slots() {
    let fixture = Fixture::new(FaultController::default());
    let (input, plan) = records(4, 10);
    let output = fixture.sort(plan, &input).into_shared();
    let mut cursors = (0..=plan.policy.fan_in)
        .map(|_| output.open(deadline()).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        output.open(deadline()).unwrap_err().code,
        "MEMORY_BUDGET_EXCEEDED"
    );
    for cursor in &mut cursors {
        assert_eq!(cursor.next().unwrap().unwrap(), input[3]);
    }
    cursors.pop();
    let all = output
        .open(deadline())
        .unwrap()
        .collect::<Result<Vec<_>>>()
        .unwrap();
    assert_eq!(all, input.iter().rev().cloned().collect::<Vec<_>>());
    drop(output);
    assert!(
        fs::read_dir(fixture.scratch.root())
            .unwrap()
            .next()
            .is_some()
    );
    drop(cursors);
    fixture.assert_clean();
}

#[test]
fn replaced_and_truncated_runs_fail_before_observing_any_record() {
    let fixture = Fixture::new(FaultController::default());
    let foreign = Fixture::new(FaultController::default());
    let (input, plan) = records(4, 10);
    let foreign_output = foreign.sort(plan, &input);
    for truncate in [false, true] {
        let output = fixture.sort(plan, &input);
        let path = &output.final_run.as_ref().unwrap().path;
        if truncate {
            OpenOptions::new()
                .write(true)
                .open(path)
                .unwrap()
                .set_len(1)
                .unwrap();
        } else {
            fs::copy(&foreign_output.final_run.as_ref().unwrap().path, path).unwrap();
        }
        let error = output
            .visit(deadline(), &mut |_| {
                panic!("unverified scratch row delivered")
            })
            .unwrap_err();
        assert_eq!(error.code, "EXTERNAL_SORT_CORRUPT");
        drop(output);
        fixture.assert_clean();
    }
    drop(foreign_output);
    foreign.assert_clean();
}

#[test]
fn memory_capacity_and_expired_deadline_fail_before_scratch_creation() {
    let fixture = Fixture::new(FaultController::default());
    let (_, plan) = records(4, 10);
    let admission = fixture.admission(plan);
    let plain_memory = SharedMemoryBudget::new(admission.admission().main_memory_bytes as usize);
    for (memory, reserve, deadline, expected) in [
        (&plain_memory, 0, deadline(), "MEMORY_BUDGET_EXCEEDED"),
        (&fixture.memory, u64::MAX, deadline(), "DEVICE_CAPACITY"),
        (
            &fixture.memory,
            0,
            Deadline::after(Duration::ZERO),
            "DEADLINE_EXCEEDED",
        ),
    ] {
        let error = ExternalSorter::create_encrypted_with_runtime(
            &fixture.scratch,
            admission,
            memory,
            reserve,
            fixture.encryption.clone(),
            deadline,
        )
        .unwrap_err();
        assert_eq!(error.code, expected);
        assert_eq!(memory.usage().used, 0);
        fixture.assert_clean();
    }
    assert_eq!(fixture.provider.generates.load(Ordering::Relaxed), 0);
}

#[test]
fn denied_keys_and_run_publication_faults_release_the_workspace() {
    let faults = FaultController::default();
    let fixture = Fixture::new(faults.clone());
    let (input, plan) = records(2, 30);
    for (generate, decrypt, injected) in [
        (true, false, false),
        (false, true, false),
        (false, false, true),
    ] {
        fixture
            .provider
            .deny_generate
            .store(generate, Ordering::Relaxed);
        fixture
            .provider
            .deny_decrypt
            .store(decrypt, Ordering::Relaxed);
        if injected {
            faults
                .arm(FaultPoint::RunWritten, 1, FaultAction::Error)
                .unwrap();
        }
        let mut sorter = fixture.create(plan);
        let telemetry = sorter.io_telemetry();
        for record in &input {
            sorter.push(record.clone()).unwrap();
        }
        let error = sorter.finish().unwrap_err();
        let expected = if injected {
            "INJECTED_IO_ERROR"
        } else {
            "EXTERNAL_SORT_SCRATCH_KEY"
        };
        assert_eq!(error.code, expected);
        let io = telemetry.snapshot().unwrap();
        assert_eq!(io.runs_verified, 0);
        assert_eq!(io.workspace_parent_syncs_completed, 1);
        fixture.assert_clean();
    }
}

#[test]
fn encrypted_run_process_exit_leaves_only_ciphertext_and_retries_in_the_same_root() {
    const CHILD_ROOT: &str = "COGNIVIUM_ENCRYPTED_SORT_EXIT_ROOT";
    const CHILD_POINT: &str = "COGNIVIUM_ENCRYPTED_SORT_EXIT_POINT";
    let (input, plan) = records(4, 60);
    if let Some(path) = std::env::var_os(CHILD_ROOT) {
        let point = match std::env::var(CHILD_POINT).unwrap().as_str() {
            "synced" => FaultPoint::RunFileSynced,
            "verified" => FaultPoint::RunVerified,
            _ => panic!("unknown encrypted scratch fault point"),
        };
        let faults = FaultController::default();
        faults.arm(point, 1, FaultAction::Exit).unwrap();
        let fixture = Fixture::open(std::path::Path::new(&path), faults);
        let _output = fixture.sort(plan, &input);
        std::process::exit(91);
    }

    for point in ["synced", "verified"] {
        let fixture = Fixture::new(FaultController::default());
        let path = fixture.scratch.root();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("workspace::protection_tests::encrypted_run_process_exit_leaves_only_ciphertext_and_retries_in_the_same_root")
            .env(CHILD_ROOT, path)
            .env(CHILD_POINT, point)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(86));
        let mut workspaces = fs::read_dir(path).unwrap();
        let orphan = workspaces.next().unwrap().unwrap().path();
        assert!(workspaces.next().is_none());
        assert!(orphan.join("owner.cgm").is_file());
        assert_ciphertext(&orphan);

        let report = fixture.scratch.reconcile(&fixture.memory).unwrap();
        assert_eq!(report.validated_workspaces, 1);
        assert_eq!(report.removed_workspaces, 1);
        assert_eq!(fixture.provider.decrypts.load(Ordering::Relaxed), 0);
        fixture.assert_clean();
        let output = fixture.sort(plan, &input);
        let actual = output
            .into_iter(deadline())
            .unwrap()
            .collect::<Result<Vec<_>>>()
            .unwrap();
        assert_eq!(actual, input.iter().rev().cloned().collect::<Vec<_>>());
        fixture.assert_clean();
    }
}
