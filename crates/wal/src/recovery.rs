use crate::{
    OpenMode, WalConfig, WalHealth, WalInspection, WalManifest,
    faults::{FaultPoint, Hooks},
    files, frame, manifest,
    model::{corrupt, io_error, limit},
};
use cognivium_common::{Result, publication::PublicationPhase, stream_io::DigestReader};
use cognivium_resource_governor::{
    DeviceIoGovernor, IoContext,
    stream_io::{GovernedReader, metadata_operation},
};
use std::{
    fs::File,
    io::{BufReader, Seek, SeekFrom},
    path::Path,
};

pub(crate) struct Scanned {
    pub inspection: WalInspection,
    pub current: File,
    pub manifest_file: File,
}

pub(crate) struct OpenResources<'a> {
    pub(crate) hooks: &'a Hooks,
    pub(crate) health: &'a WalHealth,
    pub(crate) governor: &'a DeviceIoGovernor,
    pub(crate) namespace: &'a crate::namespace::WalNamespaceCounters,
    pub(crate) recovery_memory: &'a crate::WalRecoveryMemory,
}

#[derive(Clone, Copy)]
pub(crate) struct ScanResources<'a> {
    pub(crate) governor: &'a DeviceIoGovernor,
    pub(crate) context: IoContext,
    pub(crate) namespace: &'a crate::namespace::WalNamespaceCounters,
    pub(crate) recovery_memory: &'a crate::WalRecoveryMemory,
}

pub(crate) fn scan(
    directory: &Path,
    config: &WalConfig,
    writable: bool,
    governor: &DeviceIoGovernor,
    context: IoContext,
    namespace: &crate::namespace::WalNamespaceCounters,
    recovery_memory: &crate::WalRecoveryMemory,
) -> Result<Scanned> {
    let mut frames = Vec::new();
    let mut scanned = scan_with(
        directory,
        config,
        writable,
        ScanResources {
            governor,
            context,
            namespace,
            recovery_memory,
        },
        &mut |frame| recovery_memory.push_frame(&mut frames, frame),
    )?;
    scanned.inspection.frames = frames;
    Ok(scanned)
}

pub(crate) fn scan_with(
    directory: &Path,
    config: &WalConfig,
    writable: bool,
    resources: ScanResources<'_>,
    visitor: &mut impl FnMut(crate::RecoveredFrame) -> Result<()>,
) -> Result<Scanned> {
    let ScanResources {
        governor,
        context,
        namespace,
        recovery_memory,
    } = resources;
    crate::namespace::inventory(
        directory,
        config,
        crate::namespace::InventoryMode::Strict,
        governor,
        context,
        namespace,
    )?;
    let (manifest, manifest_file) =
        manifest::read(directory, config, governor, context, namespace)?;
    for segment in &manifest.sealed {
        let opened = crate::namespace::verified_open(
            &files::segment_path(directory, segment.id),
            false,
            governor,
            context,
            namespace,
        )?;
        if opened.bytes != segment.bytes {
            return Err(corrupt("sealed WAL length mismatch"));
        }
        let reader = GovernedReader::new(opened.file, governor.clone(), context);
        let _reader_memory = recovery_memory.reserve_reader_buffer()?;
        let mut reader = DigestReader::new(BufReader::with_capacity(64 * 1024, reader));
        let (recovered, valid_len) = frame::visit(
            &mut reader,
            frame::FrameContext {
                segment_id: segment.id,
                version: frame::FrameVersion::from_number(segment.frame_version)?,
                first_commit_seq: segment.first_commit_seq,
            },
            segment.bytes,
            false,
            recovery_memory,
            visitor,
        )?;
        let (_, digest, read_bytes) = reader.finish();
        if digest != segment.digest
            || valid_len != segment.bytes
            || read_bytes != segment.bytes
            || recovered != segment.last_commit_seq - segment.first_commit_seq + 1
        {
            return Err(corrupt(
                "sealed WAL digest, frame count or coverage mismatch",
            ));
        }
    }
    let opened = crate::namespace::verified_open(
        &files::segment_path(directory, manifest.current_segment_id),
        writable,
        governor,
        context,
        namespace,
    )?;
    let mut current = opened.file;
    let observed_current_bytes = opened.bytes;
    let (current_frames, valid_current_bytes) = {
        let _reader_memory = recovery_memory.reserve_reader_buffer()?;
        let reader = GovernedReader::new(&mut current, governor.clone(), context);
        frame::visit(
            &mut BufReader::with_capacity(64 * 1024, reader),
            frame::FrameContext {
                segment_id: manifest.current_segment_id,
                version: frame::FrameVersion::from_number(manifest.current_frame_version)?,
                first_commit_seq: manifest.current_first_commit_seq,
            },
            observed_current_bytes,
            true,
            recovery_memory,
            visitor,
        )?
    };
    let recovered_head = manifest
        .durable_head
        .checked_add(current_frames)
        .ok_or_else(|| corrupt("recovered WAL head overflow"))?;
    Ok(Scanned {
        inspection: WalInspection {
            manifest,
            frames: Vec::new(),
            recovered_head,
            valid_current_bytes,
            observed_current_bytes,
            namespace: namespace.snapshot(),
            recovery_memory: recovery_memory.snapshot(),
        },
        current,
        manifest_file,
    })
}

pub(crate) fn open(
    database_dir: &Path,
    config: &WalConfig,
    mode: OpenMode,
    resources: OpenResources<'_>,
    visitor: &mut impl FnMut(crate::RecoveredFrame) -> Result<()>,
) -> Result<Scanned> {
    let OpenResources {
        hooks,
        health,
        governor,
        namespace,
        recovery_memory,
    } = resources;
    config.validate()?;
    let context = IoContext::commit_recovery();
    if !matches!(mode, OpenMode::Existing | OpenMode::ExistingReadOnly) {
        crate::namespace::create_directories(database_dir, governor, context, namespace)?;
    }
    crate::namespace::ensure_directory(database_dir, governor, context, namespace)?;
    let directory = database_dir.join("wal");
    if !matches!(mode, OpenMode::Existing | OpenMode::ExistingReadOnly)
        && !crate::namespace::path_exists(&directory, governor, context, namespace)?
    {
        crate::namespace::create_directory(&directory, governor, context, namespace)?;
    }
    let inventory = crate::namespace::inventory(
        &directory,
        config,
        crate::namespace::InventoryMode::Bootstrap,
        governor,
        context,
        namespace,
    )?;
    let has_manifest = crate::namespace::path_exists(
        &directory.join(files::MANIFEST_NAME),
        governor,
        context,
        namespace,
    )?;
    if !has_manifest {
        if matches!(mode, OpenMode::Existing | OpenMode::ExistingReadOnly) {
            return Err(corrupt("active WAL Manifest is missing"));
        }
        if !inventory.initialization_only {
            return Err(corrupt(
                "missing WAL Manifest with nonempty or unrecognized files",
            ));
        }
        inventory.admit_outputs(if inventory.segment_count == 0 { 2 } else { 1 }, config)?;
        initialize(database_dir, config, hooks, health, governor, namespace)?;
    }
    let mut scanned = scan_with(
        &directory,
        config,
        mode != OpenMode::ExistingReadOnly,
        ScanResources {
            governor,
            context: IoContext::commit_recovery(),
            namespace,
            recovery_memory,
        },
        visitor,
    )?;
    if mode == OpenMode::InitializeEmpty
        && (!scanned.inspection.manifest.sealed.is_empty()
            || scanned.inspection.observed_current_bytes != 0
            || !inventory.initialization_only)
    {
        return Err(corrupt(
            "missing root FORMAT with nonempty WAL cannot initialize",
        ));
    }
    if mode == OpenMode::ExistingReadOnly {
        if scanned.inspection.observed_current_bytes != scanned.inspection.valid_current_bytes {
            return Err(crate::model::read_only_tail(
                "read-only WAL has an uncommitted current-segment tail",
            ));
        }
        return Ok(scanned);
    }
    let result = (|| {
        let mut attempt = health.fence.begin_io(PublicationPhase::RecoverySync)?;
        hooks.hit(FaultPoint::OpenCurrentSync)?;
        metadata_operation(governor, IoContext::commit_recovery(), || {
            scanned.current.sync_all()
        })?;
        hooks.hit(FaultPoint::OpenManifestSync)?;
        metadata_operation(governor, IoContext::commit_recovery(), || {
            scanned.manifest_file.sync_all()
        })?;
        hooks.hit(FaultPoint::OpenDirectorySync)?;
        crate::namespace::sync_directory(
            &directory,
            governor,
            IoContext::commit_recovery(),
            namespace,
        )?;
        hooks.hit(FaultPoint::OpenParentSync)?;
        crate::namespace::sync_directory(
            database_dir,
            governor,
            IoContext::commit_recovery(),
            namespace,
        )?;
        if scanned.inspection.observed_current_bytes > scanned.inspection.valid_current_bytes {
            attempt.at(PublicationPhase::DataWrite);
            hooks.hit(FaultPoint::BeforeTruncate)?;
            metadata_operation(governor, IoContext::commit_recovery(), || {
                scanned
                    .current
                    .set_len(scanned.inspection.valid_current_bytes)
            })?;
            hooks.hit(FaultPoint::Truncated)?;
            attempt.at(PublicationPhase::DataSync);
            metadata_operation(governor, IoContext::commit_recovery(), || {
                scanned.current.sync_data()
            })?;
            hooks.hit(FaultPoint::TruncateSynced)?;
        }
        scanned
            .current
            .seek(SeekFrom::Start(scanned.inspection.valid_current_bytes))
            .map_err(io_error)?;
        attempt.complete();
        Ok(())
    })();
    result.map_err(|error| health.map_error(error))?;
    Ok(scanned)
}

fn initialize(
    database_dir: &Path,
    config: &WalConfig,
    hooks: &Hooks,
    health: &WalHealth,
    governor: &DeviceIoGovernor,
    namespace: &crate::namespace::WalNamespaceCounters,
) -> Result<()> {
    let directory = database_dir.join("wal");
    let bytes = manifest::encode(&WalManifest::empty(), config)?;
    let result = (|| {
        let mut attempt = health.fence.begin_io(PublicationPhase::FileCreate)?;
        let path = files::segment_path(&directory, 1);
        let current = if crate::namespace::path_exists(
            &path,
            governor,
            IoContext::commit_recovery(),
            namespace,
        )? {
            let opened = crate::namespace::verified_open(
                &path,
                true,
                governor,
                IoContext::commit_recovery(),
                namespace,
            )?;
            if opened.bytes != 0 {
                return Err(corrupt("nonempty initial WAL cannot be reused"));
            }
            opened.file
        } else {
            crate::namespace::create_new_file(
                &path,
                true,
                true,
                governor,
                IoContext::commit_recovery(),
                namespace,
            )?
        };
        hooks.hit(FaultPoint::InitialFileCreated)?;
        attempt.at(PublicationPhase::FileSync);
        metadata_operation(governor, IoContext::commit_recovery(), || {
            current.sync_all()
        })?;
        hooks.hit(FaultPoint::InitialFileSynced)?;
        crate::namespace::sync_directory(
            &directory,
            governor,
            IoContext::commit_recovery(),
            namespace,
        )?;
        crate::namespace::sync_directory(
            database_dir,
            governor,
            IoContext::commit_recovery(),
            namespace,
        )?;
        hooks.hit(FaultPoint::InitialDirectorySynced)?;
        manifest::publish(
            &directory,
            &bytes,
            &mut attempt,
            hooks,
            governor,
            IoContext::commit_recovery(),
            namespace,
        )?;
        attempt.complete();
        Ok(())
    })();
    result.map_err(|error| health.map_error(error))
}

pub(crate) fn next_head(last: u64) -> Result<u64> {
    last.checked_add(1)
        .ok_or_else(|| limit("WAL commit sequence exhausted"))
}
