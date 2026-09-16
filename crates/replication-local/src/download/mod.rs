use std::fs::{self, File};
use std::io::{Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use cognivium_common::{Digest, Result};
use cognivium_replication_api::{PackageWriter, ReplicationBatch, ReplicationPage};
use cognivium_resource_governor::{
    DeviceCapacityPermit, filesystem_capacity, stream_io::metadata_result_operation,
};

use crate::codec::PageDecoder;
use crate::faults::{DownloadFaultPoint, DownloadHooks};
use crate::store::{LocalPackageStore, manifest_file, package_name, payload_file};
use crate::{capacity, corrupt, error, io, publication};

mod ledger;
mod lock;
mod metrics;

pub use metrics::{DownloadObserver, DownloadStage, DownloadStageEvent};

use ledger::DownloadProgress as LedgerProgress;
use lock::DownloadLock;
use metrics::DownloadInstrumentation;

pub(super) const LOCK_FILE: &str = "DOWNLOAD-LOCK";
const DOWNLOADS_DIRECTORY: &str = "downloads";
const STAGE_PREFIX: &str = "d-";
const INITIAL_PREFIX: &str = ".init-";
const LEDGER_FILE: &str = "LEDGER.json";
const NEXT_LEDGER_FILE: &str = "LEDGER.next";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadProgress {
    pub package_digest: Digest,
    pub verified_pages: u32,
    pub persisted_bytes: u64,
}

#[derive(Debug)]
pub struct ResumablePackageWriter {
    store: LocalPackageStore,
    batch: ReplicationBatch,
    downloads: PathBuf,
    staging: PathBuf,
    payload: File,
    payload_hasher: blake3::Hasher,
    decoder: PageDecoder,
    progress: LedgerProgress,
    healthy: bool,
    installed: bool,
    finished: bool,
    hooks: DownloadHooks,
    instrumentation: DownloadInstrumentation,
    _lock: DownloadLock,
    _capacity: Option<DeviceCapacityPermit>,
}

impl LocalPackageStore {
    pub fn begin_resumable(&self, batch: &ReplicationBatch) -> Result<ResumablePackageWriter> {
        ResumablePackageWriter::open(self.clone(), batch)
    }

    pub fn begin_resumable_observed(
        &self,
        batch: &ReplicationBatch,
        observer: std::sync::Arc<dyn DownloadObserver>,
    ) -> Result<ResumablePackageWriter> {
        ResumablePackageWriter::open_with(
            self.clone(),
            batch,
            DownloadHooks::default(),
            DownloadInstrumentation::observed(observer),
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn begin_resumable_with_faults(
        &self,
        batch: &ReplicationBatch,
        controller: crate::DownloadFaultController,
    ) -> Result<ResumablePackageWriter> {
        ResumablePackageWriter::open_with(
            self.clone(),
            batch,
            DownloadHooks { controller },
            DownloadInstrumentation::disabled(),
        )
    }

    #[cfg(any(test, feature = "fault-injection"))]
    pub fn begin_resumable_observed_with_faults(
        &self,
        batch: &ReplicationBatch,
        observer: std::sync::Arc<dyn DownloadObserver>,
        controller: crate::DownloadFaultController,
    ) -> Result<ResumablePackageWriter> {
        ResumablePackageWriter::open_with(
            self.clone(),
            batch,
            DownloadHooks { controller },
            DownloadInstrumentation::observed(observer),
        )
    }
}

impl ResumablePackageWriter {
    pub(crate) fn open(store: LocalPackageStore, batch: &ReplicationBatch) -> Result<Self> {
        Self::open_with(
            store,
            batch,
            DownloadHooks::default(),
            DownloadInstrumentation::disabled(),
        )
    }

    fn open_with(
        store: LocalPackageStore,
        batch: &ReplicationBatch,
        hooks: DownloadHooks,
        instrumentation: DownloadInstrumentation,
    ) -> Result<Self> {
        batch.validate()?;
        let downloads = ensure_download_namespace(&store)?;
        let lock = DownloadLock::acquire(&store.root, &store.governor, store.context)?;
        let inventory = reconcile_namespace(&store, &downloads)?;
        let manifest = publication::serialize_manifest(batch, store.config.max_manifest_bytes)?;
        let manifest_digest = Digest::blake3(&manifest);
        let final_path = store.packages.join(package_name(&batch.package_digest));
        if io::path_exists(&final_path, &store.governor, store.context)? {
            let installed = store.verify(&batch.package_digest)?;
            if installed != *batch {
                return Err(corrupt(
                    "replication download package digest collides with installed content",
                ));
            }
            let payload = io::open_regular(
                &final_path.join(payload_file()),
                &store.governor,
                store.context,
            )?;
            let codec_memory =
                cognivium_common::SharedMemoryBudget::new(store.config.max_codec_memory_bytes);
            let decoder = PageDecoder::with_builtins(batch, &codec_memory)?;
            let now = now_millis()?;
            return Ok(Self {
                store,
                batch: batch.clone(),
                downloads,
                staging: final_path,
                payload,
                payload_hasher: blake3::Hasher::new(),
                decoder,
                progress: LedgerProgress {
                    package_digest: batch.package_digest.clone(),
                    manifest_digest,
                    verified_pages: batch.pages.len() as u32,
                    persisted_bytes: batch.payload_bytes,
                    prefix_digest: batch.payload_digest.clone(),
                    created_at_millis: now,
                    updated_at_millis: now,
                },
                healthy: true,
                installed: true,
                finished: false,
                hooks,
                instrumentation,
                _lock: lock,
                _capacity: None,
            });
        }
        let staging = downloads.join(stage_name(&batch.package_digest));
        let stage_exists = io::path_exists(&staging, &store.governor, store.context)?;
        enforce_inventory_bound(&store, &inventory, &staging, batch, manifest.len() as u64)?;
        if !stage_exists {
            create_initial_stage(
                &store,
                &downloads,
                &staging,
                batch,
                &manifest,
                &manifest_digest,
                DownloadServices {
                    hooks: &hooks,
                    instrumentation: &instrumentation,
                },
            )?;
        }
        io::require_real_directory(&staging, &store.governor, store.context)?;
        validate_stage_entries(&store, &staging)?;
        let installed_manifest = io::read_bounded(
            &staging.join(manifest_file()),
            store.config.max_manifest_bytes,
            "download manifest",
            &store.governor,
            store.context,
        )?;
        if installed_manifest != manifest {
            return Err(corrupt(
                "replication download manifest differs from the requested package",
            ));
        }
        let mut payload = io::open_read_write_regular(
            &staging.join(payload_file()),
            &store.governor,
            store.context,
        )?;
        let payload_length = metadata_result_operation(&store.governor, store.context, || {
            payload
                .metadata()
                .map(|metadata| metadata.len())
                .map_err(crate::io_error)
        })?;
        if payload_length > batch.payload_bytes {
            return Err(corrupt(
                "replication download payload exceeds its manifest bound",
            ));
        }
        let ledger_path = staging.join(LEDGER_FILE);
        let progress = if io::path_exists(&ledger_path, &store.governor, store.context)? {
            let bytes = io::read_bounded(
                &ledger_path,
                store.config.max_download_ledger_bytes,
                "download ledger",
                &store.governor,
                store.context,
            )?;
            ledger::decode(&bytes)?
        } else {
            recover_finalize_ready(
                &store,
                &staging,
                batch,
                &manifest_digest,
                payload_length,
                &hooks,
                &instrumentation,
            )?
        };
        validate_progress(batch, &manifest_digest, &progress)?;
        if payload_length < progress.persisted_bytes {
            return Err(corrupt(
                "replication download ledger exceeds the durable payload",
            ));
        }
        if payload_length > progress.persisted_bytes {
            io::truncate_to(
                &payload,
                progress.persisted_bytes,
                &store.governor,
                store.context,
            )?;
            io::sync_file(&payload, &store.governor, store.context)?;
        }
        remove_stale_next(&store, &staging)?;
        let codec_memory =
            cognivium_common::SharedMemoryBudget::new(store.config.max_codec_memory_bytes);
        let mut decoder = PageDecoder::with_builtins(batch, &codec_memory)?;
        let payload_hasher = instrumentation.measure(
            DownloadStage::RecoveryVerify,
            progress.persisted_bytes,
            || reverify_prefix(&store, &mut payload, batch, &progress, &mut decoder),
        )?;
        payload
            .seek(SeekFrom::Start(progress.persisted_bytes))
            .map_err(crate::io_error)?;
        let capacity = reserve_remaining_capacity(&store, batch, progress.persisted_bytes)?;
        Ok(Self {
            store,
            batch: batch.clone(),
            downloads,
            staging,
            payload,
            payload_hasher,
            decoder,
            progress,
            healthy: true,
            installed: false,
            finished: false,
            hooks,
            instrumentation,
            _lock: lock,
            _capacity: Some(capacity),
        })
    }

    pub fn progress(&self) -> DownloadProgress {
        DownloadProgress {
            package_digest: self.progress.package_digest.clone(),
            verified_pages: self.progress.verified_pages,
            persisted_bytes: self.progress.persisted_bytes,
        }
    }

    fn ensure_healthy(&self) -> Result<()> {
        if self.healthy {
            Ok(())
        } else {
            Err(error(
                "REPLICATION_DOWNLOAD_REOPEN_REQUIRED",
                "replication download durability is uncertain and must be reopened",
            ))
        }
    }

    fn checkpoint_page(&mut self, page: &ReplicationPage, encoded: &[u8]) -> Result<()> {
        self.ensure_healthy()?;
        if self.installed {
            return Err(error(
                "REPLICATION_DOWNLOAD_ALREADY_INSTALLED",
                "replication package is already installed",
            ));
        }
        let expected = self
            .batch
            .pages
            .get(self.progress.verified_pages as usize)
            .ok_or_else(|| corrupt("replication download received an extra page"))?;
        if page != expected || encoded.len() != page.encoded_bytes as usize {
            return Err(corrupt(
                "replication download page differs from its next manifest descriptor",
            ));
        }
        let instrumentation = self.instrumentation.clone();
        instrumentation.measure(DownloadStage::DecodeAndCrc, encoded.len() as u64, || {
            self.decoder.visit(page, encoded, &mut |_, _| Ok(()))
        })?;
        let result = (|| {
            instrumentation.measure(DownloadStage::PayloadAppend, encoded.len() as u64, || {
                io::write_bytes(
                    &mut self.payload,
                    encoded,
                    &self.store.governor,
                    self.store.context,
                )
            })?;
            self.hooks.hit(DownloadFaultPoint::PagePayloadWritten)?;
            self.payload_hasher.update(encoded);
            instrumentation.measure(DownloadStage::PayloadSync, encoded.len() as u64, || {
                io::sync_file(&self.payload, &self.store.governor, self.store.context)
            })?;
            self.hooks.hit(DownloadFaultPoint::PagePayloadSynced)?;
            let mut next = self.progress.clone();
            next.verified_pages = next
                .verified_pages
                .checked_add(1)
                .ok_or_else(|| corrupt("replication download page count overflows"))?;
            next.persisted_bytes = next
                .persisted_bytes
                .checked_add(encoded.len() as u64)
                .ok_or_else(|| corrupt("replication download payload length overflows"))?;
            next.prefix_digest =
                Digest::from_blake3_bytes(*self.payload_hasher.clone().finalize().as_bytes());
            next.updated_at_millis = now_millis()?;
            publish_ledger(
                &self.store,
                &self.staging,
                &next,
                LedgerPublish::Page,
                &self.hooks,
                &instrumentation,
            )?;
            self.progress = next;
            Ok(())
        })();
        if result.is_err() {
            self.healthy = false;
        }
        result
    }

    fn finish_inner(&mut self) -> Result<()> {
        self.ensure_healthy()?;
        if self.installed {
            self.finished = true;
            return Ok(());
        }
        if self.progress.verified_pages as usize != self.batch.pages.len()
            || self.progress.persisted_bytes != self.batch.payload_bytes
            || self.progress.prefix_digest != self.batch.payload_digest
        {
            return Err(corrupt(
                "replication download is missing one or more verified pages",
            ));
        }
        self.instrumentation.measure(
            DownloadStage::FinalPayloadSync,
            self.progress.persisted_bytes,
            || io::sync_file(&self.payload, &self.store.governor, self.store.context),
        )?;
        self.hooks.hit(DownloadFaultPoint::FinalPayloadSynced)?;
        io::remove_file(
            &self.staging.join(LEDGER_FILE),
            &self.store.governor,
            self.store.context,
        )?;
        self.hooks.hit(DownloadFaultPoint::FinalLedgerRemoved)?;
        self.instrumentation
            .measure(DownloadStage::StageDirectorySync, 0, || {
                io::sync_directory(&self.staging, &self.store.governor, self.store.context)
            })?;
        self.hooks.hit(DownloadFaultPoint::FinalStageSynced)?;
        let final_path = self
            .store
            .packages
            .join(package_name(&self.batch.package_digest));
        if !self.instrumentation.measure(
            DownloadStage::FinalRename,
            self.progress.persisted_bytes,
            || {
                io::rename_no_replace(
                    &self.staging,
                    &final_path,
                    &self.store.governor,
                    self.store.context,
                )
            },
        )? {
            let installed = self.store.verify(&self.batch.package_digest)?;
            if installed != self.batch {
                return Err(corrupt(
                    "replication download package digest collides with installed content",
                ));
            }
            io::remove_directory_all(&self.staging, &self.store.governor, self.store.context)?;
        } else {
            self.hooks.hit(DownloadFaultPoint::FinalRenamed)?;
        }
        self.instrumentation
            .measure(DownloadStage::PackagesDirectorySync, 0, || {
                io::sync_directory(
                    &self.store.packages,
                    &self.store.governor,
                    self.store.context,
                )
            })?;
        self.hooks.hit(DownloadFaultPoint::FinalPackagesSynced)?;
        self.instrumentation
            .measure(DownloadStage::DownloadsDirectorySync, 0, || {
                io::sync_directory(&self.downloads, &self.store.governor, self.store.context)
            })?;
        self.hooks.hit(DownloadFaultPoint::FinalDownloadsSynced)?;
        self.finished = true;
        Ok(())
    }
}

impl PackageWriter for ResumablePackageWriter {
    fn verified_pages(&self) -> u32 {
        self.progress.verified_pages
    }

    fn write_page(&mut self, page: &ReplicationPage, encoded: &[u8]) -> Result<()> {
        self.checkpoint_page(page, encoded)
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        self.finish_inner()
    }
}

fn ensure_download_namespace(store: &LocalPackageStore) -> Result<PathBuf> {
    let downloads = store.root.join(DOWNLOADS_DIRECTORY);
    match io::create_directory(&downloads, &store.governor, store.context) {
        Ok(()) => io::sync_directory(&store.root, &store.governor, store.context)?,
        Err(value) if value.code == "REPLICATION_IO" && downloads.is_dir() => {}
        Err(value) => return Err(value),
    }
    io::require_real_directory(&downloads, &store.governor, store.context)?;
    Ok(downloads)
}

#[derive(Debug, Default)]
struct DownloadInventory {
    total_bytes: u64,
    stages: std::collections::BTreeMap<PathBuf, u64>,
}

#[derive(Debug, Clone, Copy)]
struct DownloadServices<'a> {
    hooks: &'a DownloadHooks,
    instrumentation: &'a DownloadInstrumentation,
}

fn reconcile_namespace(store: &LocalPackageStore, downloads: &Path) -> Result<DownloadInventory> {
    let entries = metadata_result_operation(&store.governor, store.context, || {
        let mut entries = Vec::new();
        for entry in fs::read_dir(downloads).map_err(crate::io_error)? {
            let entry = entry.map_err(crate::io_error)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| corrupt("replication download entry name is not UTF-8"))?;
            entries.push((
                name,
                entry.path(),
                entry.file_type().map_err(crate::io_error)?,
            ));
            if entries.len() > store.config.max_download_entries {
                return Err(error(
                    "REPLICATION_DOWNLOAD_LIMIT",
                    "replication download inventory exceeds its configured bound",
                ));
            }
        }
        Ok(entries)
    })?;
    let now = now_millis()?;
    let mut removed = false;
    let mut inventory = DownloadInventory::default();
    for (name, path, kind) in entries {
        if !kind.is_dir() || kind.is_symlink() {
            return Err(corrupt(
                "replication download namespace contains a non-directory entry",
            ));
        }
        if name.starts_with(INITIAL_PREFIX) {
            validate_abandoned_initial(store, &name, &path)?;
            io::remove_directory_all(&path, &store.governor, store.context)?;
            removed = true;
        } else if !valid_stage_name(&name) {
            return Err(corrupt(
                "replication download namespace contains an unknown entry",
            ));
        } else {
            let inspected = inspect_stage(store, &name, &path)?;
            let expired = now
                .checked_sub(inspected.updated_at_millis)
                .is_some_and(|age| age > store.config.max_download_age_millis);
            if inspected.has_ledger && expired {
                io::remove_directory_all(&path, &store.governor, store.context)?;
                removed = true;
            } else {
                inventory.total_bytes = inventory
                    .total_bytes
                    .checked_add(inspected.bytes)
                    .ok_or_else(|| corrupt("replication download inventory bytes overflow"))?;
                if inventory.total_bytes > store.config.max_download_bytes {
                    return Err(error(
                        "REPLICATION_DOWNLOAD_LIMIT",
                        "replication download bytes exceed their configured bound",
                    ));
                }
                inventory.stages.insert(path, inspected.bytes);
            }
        }
    }
    if removed {
        io::sync_directory(downloads, &store.governor, store.context)?;
    }
    Ok(inventory)
}

#[derive(Debug)]
struct InspectedStage {
    bytes: u64,
    has_ledger: bool,
    updated_at_millis: u64,
}

fn inspect_stage(store: &LocalPackageStore, name: &str, stage: &Path) -> Result<InspectedStage> {
    io::require_real_directory(stage, &store.governor, store.context)?;
    let bytes = validate_stage_entries(store, stage)?;
    let manifest = io::read_bounded(
        &stage.join(manifest_file()),
        store.config.max_manifest_bytes,
        "download manifest",
        &store.governor,
        store.context,
    )?;
    let batch: ReplicationBatch = serde_json::from_slice(&manifest)
        .map_err(|value| corrupt(format!("replication download manifest is invalid: {value}")))?;
    batch.validate()?;
    if name != stage_name(&batch.package_digest)
        || publication::serialize_manifest(&batch, store.config.max_manifest_bytes)? != manifest
    {
        return Err(corrupt(
            "replication download directory is not bound to its canonical manifest",
        ));
    }
    let payload_length = metadata_result_operation(&store.governor, store.context, || {
        fs::metadata(stage.join(payload_file()))
            .map(|metadata| metadata.len())
            .map_err(crate::io_error)
    })?;
    if payload_length > batch.payload_bytes {
        return Err(corrupt(
            "replication download payload exceeds its manifest bound",
        ));
    }
    let ledger_path = stage.join(LEDGER_FILE);
    if io::path_exists(&ledger_path, &store.governor, store.context)? {
        let ledger_bytes = io::read_bounded(
            &ledger_path,
            store.config.max_download_ledger_bytes,
            "download ledger",
            &store.governor,
            store.context,
        )?;
        let progress = ledger::decode(&ledger_bytes)?;
        validate_progress(&batch, &Digest::blake3(&manifest), &progress)?;
        if payload_length < progress.persisted_bytes {
            return Err(corrupt(
                "replication download ledger exceeds the durable payload",
            ));
        }
        Ok(InspectedStage {
            bytes,
            has_ledger: true,
            updated_at_millis: progress.updated_at_millis,
        })
    } else if payload_length == batch.payload_bytes {
        Ok(InspectedStage {
            bytes,
            has_ledger: false,
            updated_at_millis: u64::MAX,
        })
    } else {
        Err(corrupt(
            "replication download without a ledger is not finalize-ready",
        ))
    }
}

fn validate_abandoned_initial(store: &LocalPackageStore, name: &str, path: &Path) -> Result<()> {
    if uuid::Uuid::parse_str(&name[INITIAL_PREFIX.len()..]).is_err() {
        return Err(corrupt(
            "replication download initialization name is invalid",
        ));
    }
    io::require_real_directory(path, &store.governor, store.context)?;
    metadata_result_operation(&store.governor, store.context, || {
        for entry in fs::read_dir(path).map_err(crate::io_error)? {
            let entry = entry.map_err(crate::io_error)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| corrupt("replication download member name is not UTF-8"))?;
            let kind = entry.file_type().map_err(crate::io_error)?;
            if !matches!(
                name.as_str(),
                "MANIFEST.json" | "PAYLOAD.bin" | LEDGER_FILE | NEXT_LEDGER_FILE
            ) || !kind.is_file()
                || kind.is_symlink()
            {
                return Err(corrupt(
                    "replication download initialization contains an invalid member",
                ));
            }
        }
        Ok(())
    })
}

fn enforce_inventory_bound(
    store: &LocalPackageStore,
    inventory: &DownloadInventory,
    staging: &Path,
    batch: &ReplicationBatch,
    manifest_bytes: u64,
) -> Result<()> {
    let existing = inventory.stages.get(staging).copied().unwrap_or(0);
    if existing == 0 && inventory.stages.len() >= store.config.max_download_entries {
        return Err(error(
            "REPLICATION_DOWNLOAD_LIMIT",
            "replication download count exceeds its configured bound",
        ));
    }
    let complete = batch
        .payload_bytes
        .checked_add(manifest_bytes)
        .and_then(|value| {
            value.checked_add(store.config.max_download_ledger_bytes.saturating_mul(2))
        })
        .ok_or_else(|| corrupt("replication download byte bound overflows"))?;
    let projected = inventory
        .total_bytes
        .checked_sub(existing)
        .and_then(|value| value.checked_add(complete))
        .ok_or_else(|| corrupt("replication download inventory byte bound overflows"))?;
    if projected > store.config.max_download_bytes {
        return Err(error(
            "REPLICATION_DOWNLOAD_LIMIT",
            "replication download bytes exceed their configured bound",
        ));
    }
    Ok(())
}

fn create_initial_stage(
    store: &LocalPackageStore,
    downloads: &Path,
    staging: &Path,
    batch: &ReplicationBatch,
    manifest: &[u8],
    manifest_digest: &Digest,
    services: DownloadServices<'_>,
) -> Result<()> {
    let hooks = services.hooks;
    let instrumentation = services.instrumentation;
    let _capacity = reserve_initial_capacity(store, batch, manifest.len() as u64)?;
    let initial = downloads.join(format!("{INITIAL_PREFIX}{}", uuid::Uuid::now_v7()));
    io::create_directory(&initial, &store.governor, store.context)?;
    hooks.hit(DownloadFaultPoint::InitialDirectoryCreated)?;
    let result = (|| {
        let mut manifest_file_handle = io::create_new_file(
            &initial.join(manifest_file()),
            &store.governor,
            store.context,
        )?;
        hooks.hit(DownloadFaultPoint::InitialManifestCreated)?;
        io::write_bytes(
            &mut manifest_file_handle,
            manifest,
            &store.governor,
            store.context,
        )?;
        hooks.hit(DownloadFaultPoint::InitialManifestWritten)?;
        io::sync_file(&manifest_file_handle, &store.governor, store.context)?;
        hooks.hit(DownloadFaultPoint::InitialManifestSynced)?;
        drop(manifest_file_handle);
        let payload = io::create_new_read_write_file(
            &initial.join(payload_file()),
            &store.governor,
            store.context,
        )?;
        hooks.hit(DownloadFaultPoint::InitialPayloadCreated)?;
        io::sync_file(&payload, &store.governor, store.context)?;
        hooks.hit(DownloadFaultPoint::InitialPayloadSynced)?;
        drop(payload);
        let progress = LedgerProgress::initial(
            batch.package_digest.clone(),
            manifest_digest.clone(),
            now_millis()?,
        );
        publish_ledger(
            store,
            &initial,
            &progress,
            LedgerPublish::Initial,
            hooks,
            instrumentation,
        )?;
        io::sync_directory(&initial, &store.governor, store.context)?;
        if !io::rename_no_replace(&initial, staging, &store.governor, store.context)? {
            return Err(error(
                "REPLICATION_DOWNLOAD_CONFLICT",
                "replication download was initialized concurrently",
            ));
        }
        hooks.hit(DownloadFaultPoint::InitialRenamed)?;
        io::sync_directory(downloads, &store.governor, store.context)?;
        hooks.hit(DownloadFaultPoint::InitialDownloadsSynced)
    })();
    if result.is_err() {
        io::remove_private(&initial);
    }
    result
}

fn validate_stage_entries(store: &LocalPackageStore, staging: &Path) -> Result<u64> {
    metadata_result_operation(&store.governor, store.context, || {
        let mut names = std::collections::BTreeSet::new();
        let mut total_bytes = 0_u64;
        for entry in fs::read_dir(staging).map_err(crate::io_error)? {
            let entry = entry.map_err(crate::io_error)?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| corrupt("replication download member name is not UTF-8"))?;
            let kind = entry.file_type().map_err(crate::io_error)?;
            if !matches!(
                name.as_str(),
                "MANIFEST.json" | "PAYLOAD.bin" | LEDGER_FILE | NEXT_LEDGER_FILE
            ) || !kind.is_file()
                || kind.is_symlink()
                || !names.insert(name)
            {
                return Err(corrupt("replication download contains an invalid member"));
            }
            total_bytes = total_bytes
                .checked_add(entry.metadata().map_err(crate::io_error)?.len())
                .ok_or_else(|| corrupt("replication download member bytes overflow"))?;
        }
        if !names.contains(manifest_file()) || !names.contains(payload_file()) {
            return Err(corrupt("replication download is missing a required member"));
        }
        Ok(total_bytes)
    })
}

fn validate_progress(
    batch: &ReplicationBatch,
    manifest_digest: &Digest,
    progress: &LedgerProgress,
) -> Result<()> {
    let pages = progress.verified_pages as usize;
    if progress.package_digest != batch.package_digest
        || &progress.manifest_digest != manifest_digest
        || pages > batch.pages.len()
    {
        return Err(corrupt(
            "replication download ledger disagrees with its manifest",
        ));
    }
    let expected = batch.pages[..pages].iter().try_fold(0_u64, |total, page| {
        total
            .checked_add(u64::from(page.encoded_bytes))
            .ok_or_else(|| corrupt("replication download page lengths overflow"))
    })?;
    if progress.persisted_bytes != expected {
        return Err(corrupt(
            "replication download ledger is not on a page boundary",
        ));
    }
    Ok(())
}

fn reverify_prefix(
    store: &LocalPackageStore,
    payload: &mut File,
    batch: &ReplicationBatch,
    progress: &LedgerProgress,
    decoder: &mut PageDecoder,
) -> Result<blake3::Hasher> {
    let mut hasher = blake3::Hasher::new();
    let mut buffer = Vec::new();
    for page in &batch.pages[..progress.verified_pages as usize] {
        buffer.resize(page.encoded_bytes as usize, 0);
        io::read_bytes_at(
            payload,
            page.encoded_offset,
            &mut buffer,
            &store.governor,
            store.context,
        )?;
        decoder.visit(page, &buffer, &mut |_, _| Ok(()))?;
        hasher.update(&buffer);
    }
    if Digest::from_blake3_bytes(*hasher.clone().finalize().as_bytes()) != progress.prefix_digest {
        return Err(corrupt(
            "replication download payload prefix digest is invalid",
        ));
    }
    Ok(hasher)
}

fn recover_finalize_ready(
    store: &LocalPackageStore,
    staging: &Path,
    batch: &ReplicationBatch,
    manifest_digest: &Digest,
    payload_length: u64,
    hooks: &DownloadHooks,
    instrumentation: &DownloadInstrumentation,
) -> Result<LedgerProgress> {
    if payload_length != batch.payload_bytes {
        return Err(corrupt(
            "replication download without a ledger is not finalize-ready",
        ));
    }
    let progress = LedgerProgress {
        package_digest: batch.package_digest.clone(),
        manifest_digest: manifest_digest.clone(),
        verified_pages: batch.pages.len() as u32,
        persisted_bytes: batch.payload_bytes,
        prefix_digest: batch.payload_digest.clone(),
        created_at_millis: now_millis()?,
        updated_at_millis: now_millis()?,
    };
    publish_ledger(
        store,
        staging,
        &progress,
        LedgerPublish::Recovery,
        hooks,
        instrumentation,
    )?;
    Ok(progress)
}

#[derive(Debug, Clone, Copy)]
enum LedgerPublish {
    Initial,
    Page,
    Recovery,
}

fn publish_ledger(
    store: &LocalPackageStore,
    staging: &Path,
    progress: &LedgerProgress,
    mode: LedgerPublish,
    hooks: &DownloadHooks,
    instrumentation: &DownloadInstrumentation,
) -> Result<()> {
    let replace = matches!(mode, LedgerPublish::Page);
    let bytes = instrumentation.measure(DownloadStage::LedgerEncode, 0, || {
        ledger::encode(progress, store.config.max_download_ledger_bytes)
    })?;
    let path = if replace {
        staging.join(NEXT_LEDGER_FILE)
    } else {
        staging.join(LEDGER_FILE)
    };
    let mut file = instrumentation.measure(DownloadStage::LedgerCreate, 0, || {
        io::create_new_file(&path, &store.governor, store.context)
    })?;
    match mode {
        LedgerPublish::Initial => hooks.hit(DownloadFaultPoint::InitialLedgerCreated)?,
        LedgerPublish::Page => hooks.hit(DownloadFaultPoint::PageLedgerCreated)?,
        LedgerPublish::Recovery => {}
    }
    instrumentation.measure(DownloadStage::LedgerWrite, bytes.len() as u64, || {
        io::write_bytes(&mut file, &bytes, &store.governor, store.context)
    })?;
    match mode {
        LedgerPublish::Initial => hooks.hit(DownloadFaultPoint::InitialLedgerWritten)?,
        LedgerPublish::Page => hooks.hit(DownloadFaultPoint::PageLedgerWritten)?,
        LedgerPublish::Recovery => {}
    }
    instrumentation.measure(DownloadStage::LedgerSync, bytes.len() as u64, || {
        io::sync_file(&file, &store.governor, store.context)
    })?;
    match mode {
        LedgerPublish::Initial => hooks.hit(DownloadFaultPoint::InitialLedgerSynced)?,
        LedgerPublish::Page => hooks.hit(DownloadFaultPoint::PageLedgerSynced)?,
        LedgerPublish::Recovery => {}
    }
    drop(file);
    if replace {
        instrumentation.measure(DownloadStage::LedgerReplace, bytes.len() as u64, || {
            io::rename_replace(
                &path,
                &staging.join(LEDGER_FILE),
                &store.governor,
                store.context,
            )
        })?;
        hooks.hit(DownloadFaultPoint::PageLedgerReplaced)?;
    }
    instrumentation.measure(DownloadStage::StageDirectorySync, 0, || {
        io::sync_directory(staging, &store.governor, store.context)
    })?;
    match mode {
        LedgerPublish::Initial => hooks.hit(DownloadFaultPoint::InitialLedgerDirectorySynced),
        LedgerPublish::Page => hooks.hit(DownloadFaultPoint::PageDirectorySynced),
        LedgerPublish::Recovery => Ok(()),
    }
}

fn remove_stale_next(store: &LocalPackageStore, staging: &Path) -> Result<()> {
    let path = staging.join(NEXT_LEDGER_FILE);
    if io::path_exists(&path, &store.governor, store.context)? {
        io::remove_file(&path, &store.governor, store.context)?;
        io::sync_directory(staging, &store.governor, store.context)?;
    }
    Ok(())
}

fn reserve_initial_capacity(
    store: &LocalPackageStore,
    batch: &ReplicationBatch,
    manifest_bytes: u64,
) -> Result<DeviceCapacityPermit> {
    let filesystem = metadata_result_operation(&store.governor, store.context, || {
        filesystem_capacity(&store.root)
    })?;
    let requested = capacity::package_upper_bound(
        batch.payload_bytes,
        manifest_bytes
            .checked_add(store.config.max_download_ledger_bytes.saturating_mul(2))
            .ok_or_else(|| corrupt("replication download capacity bound overflows"))?,
        filesystem.allocation_unit_bytes,
    )?;
    store.governor.reserve_capacity(
        filesystem.available_bytes,
        requested,
        store.config.capacity_emergency_reserve_bytes,
    )
}

fn reserve_remaining_capacity(
    store: &LocalPackageStore,
    batch: &ReplicationBatch,
    persisted_bytes: u64,
) -> Result<DeviceCapacityPermit> {
    let remaining = batch
        .payload_bytes
        .checked_sub(persisted_bytes)
        .ok_or_else(|| corrupt("replication download persisted bytes exceed payload"))?;
    let filesystem = metadata_result_operation(&store.governor, store.context, || {
        filesystem_capacity(&store.root)
    })?;
    let requested = capacity::download_growth_upper_bound(
        remaining,
        store.config.max_download_ledger_bytes,
        filesystem.allocation_unit_bytes,
    )?;
    store.governor.reserve_capacity(
        filesystem.available_bytes,
        requested,
        store.config.capacity_emergency_reserve_bytes,
    )
}

fn stage_name(digest: &Digest) -> String {
    format!("{STAGE_PREFIX}{}", digest.value)
}

fn valid_stage_name(name: &str) -> bool {
    name.len() == STAGE_PREFIX.len() + 64
        && name.starts_with(STAGE_PREFIX)
        && name[STAGE_PREFIX.len()..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

fn now_millis() -> Result<u64> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| error("REPLICATION_CLOCK", "system clock precedes Unix epoch"))?
        .as_millis();
    u64::try_from(millis)
        .map_err(|_| error("REPLICATION_CLOCK", "system clock exceeds ledger range"))
}
