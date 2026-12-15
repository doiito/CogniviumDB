use super::*;
use crate::encrypted_test_support::{Keys, protection};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;

const MARKER: &str = "retention-中文-plaintext";

#[derive(Debug)]
struct AuditedSource {
    root: PathBuf,
    opens: Arc<AtomicUsize>,
    observations: Arc<AtomicUsize>,
    tamper: AtomicBool,
}

fn run_paths(root: &Path, paths: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            run_paths(&path, paths);
        } else if path.extension().is_some_and(|ext| ext == "cgs") {
            paths.push(path);
        }
    }
}

impl RetentionExternalRecordSource for AuditedSource {
    fn scan(&self, deadline: Deadline, sink: &mut RetentionExternalRecordSink<'_>) -> Result<()> {
        self.opens.fetch_add(1, Ordering::Relaxed);
        for index in (0..17).rev() {
            deadline.check()?;
            let mut item = record(index);
            let RetentionRecord::Claim {
                key: RetentionKey::Claim { tenant, .. },
                ..
            } = &mut item
            else {
                unreachable!()
            };
            *tenant = MARKER.into();
            if !sink(item)? {
                break;
            }
            let mut paths = Vec::new();
            run_paths(&self.root, &mut paths);
            for path in paths {
                let mut bytes = std::fs::read(&path).unwrap();
                if bytes.is_empty() {
                    continue;
                }
                assert!(bytes.starts_with(b"CGVIMM01"));
                assert!(!bytes.windows(MARKER.len()).any(|b| b == MARKER.as_bytes()));
                self.observations.fetch_add(1, Ordering::Relaxed);
                if self.tamper.swap(false, Ordering::Relaxed) {
                    *bytes.last_mut().unwrap() ^= 1;
                    std::fs::write(&path, bytes).unwrap();
                }
            }
        }
        Ok(())
    }
}

struct Fixture {
    root: Option<tempfile::TempDir>,
    memory: SharedMemoryBudget,
    resources: RetentionBuildResources,
    scratch: ScratchRoot,
    keys: Arc<Keys>,
    source: RetentionExternalTableSource,
    opens: Arc<AtomicUsize>,
    observations: Arc<AtomicUsize>,
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let path = self.root.take().unwrap().keep();
            eprintln!(
                "retained encrypted retention scratch fixture: {}",
                path.display()
            );
        }
    }
}

impl Fixture {
    fn new(tamper: bool) -> Self {
        let root = tempfile::Builder::new()
            .prefix(".retention-encrypted-sort-")
            .tempdir_in(std::env::temp_dir())
            .unwrap();
        let memory = SharedMemoryBudget::new(128 * 1024 * 1024);
        let keys = Arc::new(Keys {
            generation: config().data.generation,
            ..Default::default()
        });
        let resources = RetentionBuildResources::new(
            memory.clone(),
            PageCodecRuntime::with_builtins(memory.clone()).unwrap(),
            LocatorScratchReadLimits {
                maximum_read_calls: 10_000,
                maximum_read_bytes: 64 * 1024 * 1024,
            },
        )
        .unwrap()
        .with_scratch_encryption(protection(keys.clone(), keys.generation));
        let scratch = ScratchRoot::open(
            root.path(),
            DeviceIoGovernor::new(Default::default()).unwrap(),
            ScratchLimits::default(),
        )
        .unwrap();
        let opens = Arc::new(AtomicUsize::new(0));
        let observations = Arc::new(AtomicUsize::new(0));
        let source = profile_external_retention_source(
            RetentionTable::Claim,
            103,
            Arc::new(AuditedSource {
                root: root.path().into(),
                opens: opens.clone(),
                observations: observations.clone(),
                tamper: AtomicBool::new(tamper),
            }),
            deadline(),
        )
        .unwrap();
        Self {
            root: Some(root),
            memory,
            resources,
            scratch,
            keys,
            source,
            opens,
            observations,
        }
    }

    fn plan(&self, policy: SortPolicy) -> RetentionExternalTableBuildPlan {
        plan_external_retention_table_with_resources(
            self.source.shape(),
            policy,
            config(),
            &self.resources,
        )
        .unwrap()
    }

    fn build(
        &self,
        policy: SortPolicy,
        expected: RetentionExternalTableBuildPlan,
        workspace: &mut MemoryWorkspace,
    ) -> Result<RetentionExternalTableBuildReceipt> {
        build_external_retention_table(
            RetentionExternalTableBuildRequest {
                source: self.source.clone(),
                policy,
                config: config(),
                expected,
                emergency_reserve_bytes: 0,
                deadline: deadline(),
            },
            &self.resources,
            &self.scratch,
            workspace,
        )
    }

    fn clean(&self) {
        assert!(
            std::fs::read_dir(self.root.as_ref().unwrap().path())
                .unwrap()
                .next()
                .is_none()
        );
        assert_eq!(self.memory.usage().used, 0);
    }
}

fn deadline() -> Deadline {
    Deadline::after(Duration::from_secs(10))
}

#[test]
fn encrypted_multi_run_retention_stream_has_only_ciphertext_and_exact_parent_fees() {
    let _permit = crate::test_load_admission::physical_build_permit();
    let fixture = Fixture::new(false);
    let plan = fixture.plan(policy());
    let logical = plan_external_retention_table(
        fixture.source.shape(),
        policy(),
        config(),
        fixture.resources.codecs(),
    )
    .unwrap();
    let encryption = fixture.resources.scratch_encryption().unwrap();
    assert_eq!(plan.sort, logical.sort);
    assert_eq!(
        plan.maximum_external_scratch_bytes,
        encryption.maximum_scratch_bytes(plan.sort).unwrap()
    );
    assert!(plan.maximum_external_scratch_bytes > logical.maximum_external_scratch_bytes);
    assert_eq!(
        plan.maximum_combined_memory_bytes - logical.maximum_combined_memory_bytes,
        encryption.maximum_memory_bytes(plan.sort).unwrap() as u64
    );
    let prepaid = fixture
        .memory
        .reserve(fixture.memory.usage().limit - plan.maximum_combined_memory_bytes as usize)
        .unwrap();
    let mut workspace = MemoryWorkspace::default();
    let receipt = fixture.build(policy(), plan, &mut workspace).unwrap();
    assert!(fixture.observations.load(Ordering::Relaxed) > 0);
    assert!(fixture.keys.generates.load(Ordering::Relaxed) > 1);
    assert!(fixture.keys.decrypts.load(Ordering::Relaxed) > 1);
    assert!(receipt.sort_io.runs_created > 1);
    assert!(receipt.sort_io.peak_live_run_bytes <= plan.maximum_external_scratch_bytes);
    resident_tests::scrub(&workspace, 17);
    drop(prepaid);
    fixture.clean();
}

#[test]
fn encrypted_retention_rejects_short_parent_foreign_generation_and_plain_plan_before_io() {
    let _permit = crate::test_load_admission::physical_build_permit();
    let fixture = Fixture::new(false);
    let plan = fixture.plan(policy());
    let plain = plan_external_retention_table(
        fixture.source.shape(),
        policy(),
        config(),
        fixture.resources.codecs(),
    )
    .unwrap();
    let mut workspace = MemoryWorkspace::default();
    assert!(fixture.build(policy(), plain, &mut workspace).is_err());
    let held = fixture
        .memory
        .reserve(fixture.memory.usage().limit - plan.maximum_combined_memory_bytes as usize + 1)
        .unwrap();
    assert!(fixture.build(policy(), plan, &mut workspace).is_err());
    drop(held);
    let wrong = fixture
        .resources
        .clone()
        .with_scratch_encryption(protection(
            fixture.keys.clone(),
            fixture.keys.generation + 1,
        ));
    assert!(
        plan_external_retention_table_with_resources(
            fixture.source.shape(),
            policy(),
            config(),
            &wrong
        )
        .is_err()
    );
    assert!(
        fixture
            .resources
            .scratch_encryption()
            .unwrap()
            .for_generation(0)
            .is_err()
    );
    assert_eq!(fixture.opens.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.keys.generates.load(Ordering::Relaxed), 0);
    assert!(workspace.finals.is_empty());
    fixture.clean();
}

#[test]
fn encrypted_retention_kms_denial_unwind_and_run_tamper_never_fall_back_to_plaintext() {
    let _permit = crate::test_load_admission::physical_build_permit();
    for mode in 0..3 {
        let fixture = Fixture::new(mode == 2);
        fixture.keys.deny.store(mode == 0, Ordering::Relaxed);
        fixture.keys.panic.store(mode == 1, Ordering::Relaxed);
        let plan = fixture.plan(policy());
        let mut workspace = MemoryWorkspace::default();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            fixture.build(policy(), plan, &mut workspace)
        }));
        if mode == 1 {
            assert!(result.is_err());
        } else {
            assert!(result.unwrap().is_err());
        }
        assert!(fixture.keys.generates.load(Ordering::Relaxed) > 0);
        assert!(workspace.finals.is_empty());
        fixture.clean();
    }
}

#[test]
fn encrypted_retention_resident_sort_keeps_original_plan_and_uses_no_kms_or_scratch() {
    let _permit = crate::test_load_admission::physical_build_permit();
    let fixture = Fixture::new(false);
    let mut policy = policy();
    policy.maximum_records_per_run = 64;
    let plan = fixture.plan(policy);
    let plain = plan_external_retention_table(
        fixture.source.shape(),
        policy,
        config(),
        fixture.resources.codecs(),
    )
    .unwrap();
    assert_eq!(plan, plain);
    let mut workspace = MemoryWorkspace::default();
    assert_eq!(
        fixture.build(policy, plan, &mut workspace).unwrap().sort_io,
        Default::default()
    );
    assert_eq!(fixture.keys.generates.load(Ordering::Relaxed), 0);
    assert_eq!(fixture.observations.load(Ordering::Relaxed), 0);
    resident_tests::scrub(&workspace, 17);
    fixture.clean();
}

struct LateFinalWorkspace {
    inner: MemoryWorkspace,
    deadline: Deadline,
    reached: bool,
}

impl ArtifactBuildWorkspace for LateFinalWorkspace {
    fn write_scratch(&mut self, emitter: &mut dyn ArtifactFileEmitter) -> Result<ScratchArtifact> {
        self.inner.write_scratch(emitter)
    }
    fn open_scratch(&self, id: ScratchId) -> Result<ScratchArtifact> {
        self.inner.open_scratch(id)
    }
    fn remove_scratch(&mut self, id: ScratchId) -> Result<()> {
        self.inner.remove_scratch(id)
    }
    fn write_final(
        &mut self,
        name: &str,
        emitter: &mut dyn ArtifactFileEmitter,
    ) -> Result<ArtifactFile> {
        let file = self.inner.write_final(name, emitter)?;
        if name == "claim.tree" {
            self.reached = true;
            while self.deadline.check().is_ok() {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        Ok(file)
    }
}

#[test]
fn encrypted_retention_last_write_expiry_cannot_return_a_successful_table_receipt() {
    let _permit = crate::test_load_admission::physical_build_permit();
    let fixture = Fixture::new(false);
    let source = profiled(Vec::new(), Arc::new(AtomicUsize::new(0)));
    let expected = plan_external_retention_table_with_resources(
        source.shape(),
        policy(),
        config(),
        &fixture.resources,
    )
    .unwrap();
    // All root/profile/codec setup precedes the unchanged 20ms test endpoint.
    let deadline = Deadline::after(Duration::from_millis(20));
    let mut workspace = LateFinalWorkspace {
        inner: MemoryWorkspace::default(),
        deadline,
        reached: false,
    };
    let error = build_external_retention_table(
        RetentionExternalTableBuildRequest {
            source,
            policy: policy(),
            config: config(),
            expected,
            emergency_reserve_bytes: 0,
            deadline,
        },
        &fixture.resources,
        &fixture.scratch,
        &mut workspace,
    )
    .unwrap_err();
    assert!(workspace.reached);
    assert_eq!(error.code, "DEADLINE_EXCEEDED");
    assert_eq!(workspace.inner.finals.len(), 2);
    fixture.clean();
}
