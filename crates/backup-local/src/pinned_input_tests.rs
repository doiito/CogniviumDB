use std::fs::{self, File};
use std::io::Cursor;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use cognivium_common::SharedMemoryBudget;
use cognivium_common::stream_io::blake3_read_exact;

use crate::{BackupLimits, BackupPlan, BackupSource, BackupSourceExtent};

mod accounting;
mod backend;
mod faults;
mod protocol;
mod source_binding;

fn descriptor(path: &std::path::Path, bytes: &[u8]) -> BackupSource {
    BackupSource {
        source: path.to_path_buf(),
        bytes: bytes.len() as u64,
        expected_digest: Some(cognivium_common::Digest::blake3(bytes)),
    }
}

fn owned_plan(memory: &SharedMemoryBudget) -> BackupPlan {
    BackupPlan::new(BackupLimits::default())
        .unwrap()
        .with_source_owner_memory(memory)
        .unwrap()
}

#[derive(Debug, Default)]
struct Calls {
    reads: AtomicUsize,
    metadata: AtomicUsize,
    dropped: AtomicUsize,
    marker_seen_at_drop: AtomicBool,
}

#[derive(Debug)]
struct TracedInput {
    file: File,
    calls: Arc<Calls>,
    marker: std::path::PathBuf,
}

impl cognivium_common::positioned_io::PositionedRead for TracedInput {
    fn read_at(&self, output: &mut [u8], offset: u64) -> std::io::Result<usize> {
        self.calls.reads.fetch_add(1, Ordering::SeqCst);
        cognivium_common::positioned_io::PositionedRead::read_at(&self.file, output, offset)
    }
}

impl crate::BackupReadSource for TracedInput {
    fn physical_bytes(&self) -> std::io::Result<u64> {
        self.calls.metadata.fetch_add(1, Ordering::SeqCst);
        crate::BackupReadSource::physical_bytes(&self.file)
    }
}

impl Drop for TracedInput {
    fn drop(&mut self) {
        self.calls.dropped.fetch_add(1, Ordering::SeqCst);
        self.calls
            .marker_seen_at_drop
            .store(self.marker.exists(), Ordering::SeqCst);
    }
}

fn traced(
    path: &std::path::Path,
    output: &std::path::Path,
    calls: &Arc<Calls>,
) -> Arc<dyn crate::BackupReadSource> {
    Arc::new(TracedInput {
        file: File::open(path).unwrap(),
        calls: calls.clone(),
        marker: output.join(crate::MANIFEST),
    })
}

pub(super) struct FailureRoot(Option<tempfile::TempDir>);

impl FailureRoot {
    pub(super) fn new() -> Self {
        Self(Some(tempfile::tempdir().unwrap()))
    }

    pub(super) fn path(&self) -> &std::path::Path {
        self.0.as_ref().unwrap().path()
    }
}

impl Drop for FailureRoot {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "retained_pinned_backup_failure_root={}",
                self.0.take().unwrap().keep().display()
            );
        }
    }
}

#[test]
fn retained_input_keeps_original_version_after_source_path_replacement() {
    let root = FailureRoot::new();
    let source = root.path().join("source");
    let original = b"original-backup-version";
    let replacement = b"replaced-backup-version";
    assert_eq!(original.len(), replacement.len());
    fs::write(&source, original).unwrap();
    let held_original = File::open(&source).unwrap();
    let memory = SharedMemoryBudget::new(64 * 1024);
    let mut plan = BackupPlan::new(BackupLimits::default())
        .unwrap()
        .with_source_owner_memory(&memory)
        .unwrap();
    plan.add_pinned(
        "wal/current".into(),
        BackupSource {
            source: source.clone(),
            bytes: original.len() as u64,
            expected_digest: Some(
                blake3_read_exact(&mut Cursor::new(original), original.len() as u64).unwrap(),
            ),
        },
        Arc::new(held_original.try_clone().unwrap()),
        BackupSourceExtent::Complete,
    )
    .unwrap();
    let replacement_path = root.path().join("replacement");
    fs::write(&replacement_path, replacement).unwrap();
    fs::rename(replacement_path, &source).unwrap();
    assert_eq!(
        held_original.metadata().unwrap().len(),
        original.len() as u64
    );
    let output = root.path().join("backup");
    crate::publish(plan, &output, 7, 1, |_| Ok(())).unwrap();
    assert_eq!(fs::read(output.join("wal/current")).unwrap(), original);
    assert_eq!(fs::read(source).unwrap(), replacement);
    assert_eq!(memory.usage().used, 0);
}
