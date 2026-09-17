use std::{
    fs,
    path::{Path, PathBuf},
};

use cognivium_common::{Digest, Result, SharedMemoryBudget, StableError, stream_io::FileIntegrity};
use cognivium_replication_api::{
    PackageSink, PackageSource, ReplicationBatch, ResumablePackageSink,
};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{metadata_operation, metadata_result_operation},
};

use crate::{
    ReplicationBackupFile, codec::PageDecoder, corrupt, error, io, writer::LocalPackageWriter,
};

const PACKAGES_DIRECTORY: &str = "packages";
const MANIFEST_FILE: &str = "MANIFEST.json";
const PAYLOAD_FILE: &str = "PAYLOAD.bin";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalReplicationConfig {
    pub max_inventory_entries: usize,
    pub max_manifest_bytes: u64,
    pub max_export_payload_bytes: u64,
    pub max_control_bytes: u64,
    pub max_retention_bytes: u64,
    pub max_download_ledger_bytes: u64,
    pub max_download_entries: usize,
    pub max_download_bytes: u64,
    pub max_download_age_millis: u64,
    pub max_codec_memory_bytes: usize,
    pub capacity_emergency_reserve_bytes: u64,
}

impl Default for LocalReplicationConfig {
    fn default() -> Self {
        Self {
            max_inventory_entries: 100_000,
            max_manifest_bytes: 8 * 1024 * 1024,
            max_export_payload_bytes: 64 * 1024 * 1024 * 1024,
            max_control_bytes: 64 * 1024,
            max_retention_bytes: 128 * 1024,
            max_download_ledger_bytes: 64 * 1024,
            max_download_entries: 16,
            max_download_bytes: 128 * 1024 * 1024 * 1024,
            max_download_age_millis: 7 * 24 * 60 * 60 * 1_000,
            max_codec_memory_bytes: 512 * 1024 * 1024,
            capacity_emergency_reserve_bytes: 1024 * 1024 * 1024,
        }
    }
}

impl LocalReplicationConfig {
    pub fn validate(self) -> Result<Self> {
        if self.max_inventory_entries == 0
            || self.max_manifest_bytes == 0
            || self.max_export_payload_bytes == 0
            || self.max_codec_memory_bytes == 0
            || !(1024..=1024 * 1024).contains(&self.max_control_bytes)
            || !(1024..=16 * 1024 * 1024).contains(&self.max_retention_bytes)
            || !(1024..=1024 * 1024).contains(&self.max_download_ledger_bytes)
            || !(1..=1024).contains(&self.max_download_entries)
            || self.max_download_bytes < 1024
            || self.max_download_age_millis == 0
        {
            return Err(error(
                "REPLICATION_CONFIG",
                "replication inventory, manifest, export or control limits are invalid",
            ));
        }
        Ok(self)
    }

    pub fn control_state_memory_upper_bound(&self) -> Result<usize> {
        let bytes = self
            .max_control_bytes
            .checked_mul(3)
            .ok_or_else(|| error("REPLICATION_CONFIG", "source state memory bound overflows"))?;
        usize::try_from(bytes).map_err(|_| {
            error(
                "REPLICATION_CONFIG",
                "source state exceeds the address space",
            )
        })
    }

    pub fn source_state_memory_upper_bound(&self) -> Result<usize> {
        self.control_state_memory_upper_bound()
    }

    pub fn source_state_update_memory_upper_bound(&self) -> Result<usize> {
        self.source_state_memory_upper_bound()?
            .checked_mul(2)
            .ok_or_else(|| error("REPLICATION_CONFIG", "source state update memory overflows"))
    }

    pub fn retention_state_memory_upper_bound(&self) -> Result<usize> {
        let bytes = self.max_retention_bytes.checked_mul(3).ok_or_else(|| {
            error(
                "REPLICATION_CONFIG",
                "retention state memory bound overflows",
            )
        })?;
        usize::try_from(bytes).map_err(|_| {
            error(
                "REPLICATION_CONFIG",
                "retention state exceeds the address space",
            )
        })
    }

    pub fn retention_state_update_memory_upper_bound(&self) -> Result<usize> {
        self.retention_state_memory_upper_bound()?
            .checked_mul(2)
            .ok_or_else(|| {
                error(
                    "REPLICATION_CONFIG",
                    "retention state update memory overflows",
                )
            })
    }
}

#[derive(Debug, Clone)]
pub struct LocalPackageStore {
    pub(crate) root: PathBuf,
    pub(crate) packages: PathBuf,
    pub(crate) governor: DeviceIoGovernor,
    pub(crate) context: IoContext,
    pub(crate) config: LocalReplicationConfig,
}

impl LocalPackageStore {
    pub fn open(
        root: impl AsRef<Path>,
        governor: DeviceIoGovernor,
        config: LocalReplicationConfig,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        let context = IoContext::maintenance();
        io::create_directories(&root, &governor, context)?;
        io::require_real_directory(&root, &governor, context)?;
        let packages = root.join(PACKAGES_DIRECTORY);
        match io::create_directory(&packages, &governor, context) {
            Ok(()) => io::sync_directory(&root, &governor, context)?,
            Err(value) if value.code == "REPLICATION_IO" && packages.is_dir() => {}
            Err(value) => return Err(value),
        }
        io::require_real_directory(&packages, &governor, context)?;
        let store = Self {
            root,
            packages,
            governor,
            context,
            config: config.validate()?,
        };
        store.reconcile_private_gc()?;
        Ok(store)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn verify(&self, package: &Digest) -> Result<ReplicationBatch> {
        validate_digest(package)?;
        let directory = self.packages.join(package_name(package));
        let (batch, _) = self.load_manifest_document(&directory, Some(package))?;
        self.verify_payload(&directory, &batch)?;
        Ok(batch)
    }

    /// Return the exact, fully verified files required to prove and resume
    /// from the last source package after a physical database restore.
    pub fn backup_anchor(&self, package: &Digest) -> Result<Vec<ReplicationBackupFile>> {
        validate_digest(package)?;
        let name = package_name(package);
        let directory = self.packages.join(&name);
        let (batch, manifest_bytes) = self.load_manifest_document(&directory, Some(package))?;
        self.verify_payload(&directory, &batch)?;
        Ok(vec![
            ReplicationBackupFile::new(
                PathBuf::from(PACKAGES_DIRECTORY)
                    .join(&name)
                    .join(MANIFEST_FILE),
                directory.join(MANIFEST_FILE),
                FileIntegrity {
                    bytes: manifest_bytes.len() as u64,
                    digest: Digest::blake3(&manifest_bytes),
                },
            ),
            ReplicationBackupFile::new(
                PathBuf::from(PACKAGES_DIRECTORY)
                    .join(name)
                    .join(PAYLOAD_FILE),
                directory.join(PAYLOAD_FILE),
                FileIntegrity {
                    bytes: batch.payload_bytes,
                    digest: batch.payload_digest,
                },
            ),
        ])
    }

    fn verify_payload(&self, directory: &Path, batch: &ReplicationBatch) -> Result<()> {
        let codec_memory = SharedMemoryBudget::new(self.config.max_codec_memory_bytes);
        let mut decoder = PageDecoder::with_builtins(batch, &codec_memory)?;
        let mut payload =
            io::open_regular(&directory.join(PAYLOAD_FILE), &self.governor, self.context)?;
        let length = metadata_operation(&self.governor, self.context, || payload.metadata())
            .map_err(map_governed)?
            .len();
        if length != batch.payload_bytes {
            return Err(corrupt(
                "replication payload length disagrees with manifest",
            ));
        }
        let mut hasher = blake3::Hasher::new();
        let mut buffer = Vec::new();
        for page in &batch.pages {
            let length = page.encoded_bytes as usize;
            buffer.resize(length, 0);
            io::read_bytes_at(
                &mut payload,
                page.encoded_offset,
                &mut buffer,
                &self.governor,
                self.context,
            )?;
            decoder.visit(page, &buffer, &mut |_, _| Ok(()))?;
            hasher.update(&buffer);
        }
        if Digest::from_blake3_bytes(*hasher.finalize().as_bytes()) != batch.payload_digest {
            return Err(corrupt("replication payload BLAKE3 mismatch"));
        }
        Ok(())
    }

    pub(crate) fn load_manifest(
        &self,
        directory: &Path,
        expected: Option<&Digest>,
    ) -> Result<ReplicationBatch> {
        self.load_manifest_document(directory, expected)
            .map(|(batch, _)| batch)
    }

    fn load_manifest_document(
        &self,
        directory: &Path,
        expected: Option<&Digest>,
    ) -> Result<(ReplicationBatch, Vec<u8>)> {
        io::require_real_directory(directory, &self.governor, self.context)?;
        let bytes = io::read_bounded(
            &directory.join(MANIFEST_FILE),
            self.config.max_manifest_bytes,
            "manifest",
            &self.governor,
            self.context,
        )?;
        let batch: ReplicationBatch = serde_json::from_slice(&bytes)
            .map_err(|value| corrupt(format!("replication manifest is invalid: {value}")))?;
        batch.validate()?;
        if expected.is_some_and(|digest| digest != &batch.package_digest)
            || directory.file_name().and_then(|value| value.to_str())
                != Some(package_name(&batch.package_digest).as_str())
        {
            return Err(corrupt(
                "replication package directory is not bound to its manifest digest",
            ));
        }
        Ok((batch, bytes))
    }

    pub(crate) fn inventory(&self) -> Result<Vec<ReplicationBatch>> {
        let entries = metadata_result_operation(&self.governor, self.context, || {
            let mut paths = Vec::new();
            for entry in fs::read_dir(&self.packages).map_err(crate::io_error)? {
                let entry = entry.map_err(crate::io_error)?;
                paths.push((
                    entry.file_name(),
                    entry.path(),
                    entry.file_type().map_err(crate::io_error)?,
                ));
                if paths.len() > self.config.max_inventory_entries {
                    return Err(error(
                        "REPLICATION_INVENTORY_LIMIT",
                        "replication package inventory exceeds its configured bound",
                    ));
                }
            }
            Ok(paths)
        })?;
        let mut batches = Vec::new();
        for (name, path, file_type) in entries {
            let Some(name) = name.to_str() else {
                return Err(corrupt("replication package entry name is not UTF-8"));
            };
            if name.starts_with(".stage-") || name.starts_with(".gc-") {
                continue;
            }
            if !name.starts_with("p-") || !file_type.is_dir() || file_type.is_symlink() {
                return Err(corrupt(
                    "replication package inventory contains an invalid entry",
                ));
            }
            batches.push(self.load_manifest(&path, None)?);
        }
        batches.sort_by_key(|batch| batch.first_commit_seq);
        for pair in batches.windows(2) {
            if pair[0].first_commit_seq == pair[1].first_commit_seq {
                return Err(corrupt("replication inventory has duplicate commit starts"));
            }
        }
        Ok(batches)
    }

    /// Loads and validates an immutable package manifest without reading its payload.
    pub fn manifest(&self, package: &Digest) -> Result<ReplicationBatch> {
        validate_digest(package)?;
        let directory = self.packages.join(package_name(package));
        metadata_result_operation(&self.governor, self.context, || match fs::symlink_metadata(
            &directory,
        ) {
            Ok(_) => Ok(()),
            Err(value) if value.kind() == std::io::ErrorKind::NotFound => Err(error(
                "REPLICATION_PACKAGE_MISSING",
                "replication package is absent",
            )),
            Err(value) => Err(crate::io_error(value)),
        })?;
        self.load_manifest(&directory, Some(package))
    }
}

impl PackageSource for LocalPackageStore {
    fn next_batch(&self, after_commit_seq: u64) -> Result<Option<ReplicationBatch>> {
        let expected = after_commit_seq
            .checked_add(1)
            .ok_or_else(|| error("REPLICA_CONTINUITY", "replication head is exhausted"))?;
        let inventory = self.inventory()?;
        if let Some(batch) = inventory
            .iter()
            .find(|batch| batch.first_commit_seq == expected)
        {
            return Ok(Some(batch.clone()));
        }
        if inventory
            .iter()
            .any(|batch| batch.first_commit_seq > expected)
        {
            return Err(error(
                "REPLICA_CONTINUITY",
                "replication package inventory has a commit gap",
            ));
        }
        Ok(None)
    }

    fn read_page(&self, package: &Digest, ordinal: u32, output: &mut [u8]) -> Result<usize> {
        validate_digest(package)?;
        let directory = self.packages.join(package_name(package));
        let batch = self.load_manifest(&directory, Some(package))?;
        let page = batch
            .pages
            .get(ordinal as usize)
            .filter(|page| page.ordinal == ordinal)
            .ok_or_else(|| error("REPLICATION_PAGE_MISSING", "replication page is absent"))?;
        let length = page.encoded_bytes as usize;
        if output.len() < length {
            return Err(error(
                "REPLICATION_BUFFER_LIMIT",
                "replication page output buffer is too small",
            ));
        }
        let mut payload =
            io::open_regular(&directory.join(PAYLOAD_FILE), &self.governor, self.context)?;
        io::read_bytes_at(
            &mut payload,
            page.encoded_offset,
            &mut output[..length],
            &self.governor,
            self.context,
        )?;
        Ok(length)
    }
}

impl PackageSink for LocalPackageStore {
    fn begin(
        &self,
        batch: &ReplicationBatch,
    ) -> Result<Box<dyn cognivium_replication_api::PackageWriter>> {
        Ok(Box::new(LocalPackageWriter::begin(self.clone(), batch)?))
    }
}

impl LocalPackageStore {
    pub fn begin_observed(
        &self,
        batch: &ReplicationBatch,
        observer: std::sync::Arc<dyn crate::DownloadObserver>,
    ) -> Result<Box<dyn cognivium_replication_api::PackageWriter>> {
        Ok(Box::new(LocalPackageWriter::begin_observed(
            self.clone(),
            batch,
            observer,
        )?))
    }
}

impl ResumablePackageSink for LocalPackageStore {
    fn begin_resumable(
        &self,
        batch: &ReplicationBatch,
    ) -> Result<Box<dyn cognivium_replication_api::PackageWriter>> {
        Ok(Box::new(crate::download::ResumablePackageWriter::open(
            self.clone(),
            batch,
        )?))
    }
}

pub(crate) fn package_name(digest: &Digest) -> String {
    format!("p-{}", digest.value)
}

pub(crate) fn manifest_file() -> &'static str {
    MANIFEST_FILE
}

pub(crate) fn payload_file() -> &'static str {
    PAYLOAD_FILE
}

fn validate_digest(digest: &Digest) -> Result<()> {
    if digest.algorithm != "blake3"
        || digest.value.len() != 64
        || !digest
            .value
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        Err(error(
            "INVALID_REPLICATION",
            "replication package digest is invalid",
        ))
    } else {
        Ok(())
    }
}

fn map_governed(value: StableError) -> StableError {
    if value.code == "IO_ERROR" {
        error("REPLICATION_IO", value.message)
    } else {
        value
    }
}
