//! Shared real encrypted root fixture; failures retain the whole parent tree.
use super::super::root_metadata::map_error;
use super::root_upgrade::CapturedRootUpgrade;
use super::tests::{FakeProvider, governor, replay_resources, resources};
use super::*;
use crate::engine::test_tempdir as tempfile;
use cognivium_common::database_format::ENCRYPTED_ROOT_V2;
use cognivium_resource_governor::{DeviceIoOperationLimits, DeviceIoOperationObserver};
use std::{sync::atomic::Ordering, time::Duration};
pub(super) const DATABASE_ID: [u8; 16] = [51; 16];

pub(super) struct Input(Option<tempfile::TempDir>);
impl Drop for Input {
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(root) = self.0.take()
        {
            eprintln!("root_upgrade_retained_input={}", root.keep().display());
        }
    }
}

pub(super) struct Fixture {
    pub(super) runtime: EncryptedDatabaseRuntime,
    pub(super) parent: SharedMemoryBudget,
    pub(super) provider: Arc<FakeProvider>,
    pub(super) io: DeviceIoGovernor,
    pub(super) directory: PathBuf,
    pub(super) _input: Input,
}

impl Fixture {
    pub(super) fn close(self) -> Closed {
        let Self {
            runtime,
            parent,
            provider,
            io,
            directory,
            _input,
        } = self;
        drop(runtime);
        Closed {
            parent,
            provider,
            io,
            directory,
            _input,
        }
    }

    pub(super) fn new(legacy: bool) -> Self {
        Self::owned(
            legacy,
            SharedMemoryBudget::new(64 * 1024 * 1024),
            governor(),
        )
    }

    pub(super) fn owned(legacy: bool, parent: SharedMemoryBudget, io: DeviceIoGovernor) -> Self {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("db");
        fs::create_dir(&directory).unwrap();
        let config = DatabaseConfig::new(&directory);
        let provider = Arc::new(FakeProvider::default());
        let empty = EncryptedBootstrap::open_empty(
            &directory,
            resources(io.clone(), provider.clone(), DATABASE_ID),
        )
        .unwrap();
        // The real None WAL/Storage owners are built first. This L1 exercises
        // the exact root capability boundary, not old-binary compatibility.
        if legacy {
            fs::write(directory.join("FORMAT"), ENCRYPTED_ROOT_V2).unwrap();
        }
        drop(empty);
        let replay_memory = MemoryConsolidationMemory::new_replay(parent.clone());
        let replayed = EncryptedBootstrap::open_replayed_for_runtime(
            &config,
            resources(io.clone(), provider.clone(), DATABASE_ID),
            replay_resources(&config, &parent, &replay_memory),
        )
        .unwrap();
        let runtime = replayed
            .into_database_runtime(
                EncryptedIndexRuntimeResources {
                    index_memory: &IndexMemoryRuntime::isolated(64 * 1024 * 1024),
                    metadata_memory: &SharedMemoryBudget::new(64 * 1024),
                    paged_vector: &PagedVectorResources::isolated(64 * 1024 * 1024),
                    paged_fulltext: &PagedFullTextResources::isolated(64 * 1024 * 1024),
                    learned_sparse: None,
                },
                SharedMemoryBudget::new(16 * 1024 * 1024),
            )
            .unwrap();
        Self {
            runtime,
            parent,
            provider,
            io,
            directory,
            _input: Input(Some(root)),
        }
    }

    pub(super) fn operation(
        &self,
        bytes: u64,
        metadata: u64,
    ) -> (DeviceIoGovernor, DeviceIoOperationObserver) {
        self.io
            .observe_operation(
                &SharedMemoryBudget::new(512),
                DeviceIoOperationLimits {
                    maximum_admitted_data_bytes: bytes,
                    maximum_metadata_operations: metadata,
                },
                Deadline::after(Duration::from_secs(30)),
            )
            .unwrap()
    }

    pub(super) fn capture(&self, operation: &DeviceIoGovernor) -> Result<CapturedRootUpgrade> {
        operation
            .run_with_inherited_deadline(None, || {
                Ok(self.runtime.capture_root_upgrade(Deadline::unbounded()))
            })
            .map_err(map_error)?
    }

    pub(super) fn keys(&self) -> (usize, usize) {
        (
            self.provider.generates.load(Ordering::SeqCst),
            self.provider.decrypts.load(Ordering::SeqCst),
        )
    }

    pub(super) fn ingest(&self, key: &str) {
        self.runtime
            .ingest("root-upgrade", key, crate::engine::tests::input())
            .unwrap();
    }
}

pub(super) struct Closed {
    pub(super) parent: SharedMemoryBudget,
    pub(super) provider: Arc<FakeProvider>,
    pub(super) io: DeviceIoGovernor,
    pub(super) directory: PathBuf,
    pub(super) _input: Input,
}

impl Closed {
    pub(super) fn resources(&self) -> EncryptedBootstrapResources {
        resources(self.io.clone(), self.provider.clone(), DATABASE_ID)
    }
    pub(super) fn config(&self) -> DatabaseConfig {
        DatabaseConfig::new(&self.directory)
    }
    pub(super) fn replayed(&self) -> Result<EncryptedReplayedBootstrap> {
        let config = self.config();
        let memory = MemoryConsolidationMemory::new_replay(self.parent.clone());
        EncryptedBootstrap::open_replayed_for_runtime(
            &config,
            self.resources(),
            replay_resources(&config, &self.parent, &memory),
        )
    }
    pub(super) fn reopen(&self) -> Result<EncryptedDatabaseRuntime> {
        self.replayed()?.into_database_runtime(
            EncryptedIndexRuntimeResources {
                index_memory: &IndexMemoryRuntime::isolated(64 * 1024 * 1024),
                metadata_memory: &SharedMemoryBudget::new(64 * 1024),
                paged_vector: &PagedVectorResources::isolated(64 * 1024 * 1024),
                paged_fulltext: &PagedFullTextResources::isolated(64 * 1024 * 1024),
                learned_sparse: None,
            },
            SharedMemoryBudget::new(16 * 1024 * 1024),
        )
    }
}
