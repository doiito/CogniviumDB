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
    fs::{self, File, OpenOptions},
    io::{BufReader, Seek, SeekFrom},
    path::Path,
};

pub(crate) struct Scanned {
    pub inspection: WalInspection,
    pub current: File,
    pub manifest_file: File,
}

pub(crate) fn scan(
    directory: &Path,
    config: &WalConfig,
    writable: bool,
    governor: &DeviceIoGovernor,
    context: IoContext,
) -> Result<Scanned> {
    let mut frames = Vec::new();
    let mut scanned = scan_with(
        directory,
        config,
        writable,
        governor,
        context,
        &mut |frame| {
            frames.push(frame);
            Ok(())
        },
    )?;
    scanned.inspection.frames = frames;
    Ok(scanned)
}

pub(crate) fn scan_with(
    directory: &Path,
    config: &WalConfig,
    writable: bool,
    governor: &DeviceIoGovernor,
    context: IoContext,
    visitor: &mut impl FnMut(crate::RecoveredFrame) -> Result<()>,
) -> Result<Scanned> {
    files::Inventory::read(directory, config)?;
    let (manifest, manifest_file) = manifest::read(directory, config, governor, context)?;
    for segment in &manifest.sealed {
        let file = files::open_regular(&files::segment_path(directory, segment.id), false)?;
        if file.metadata().map_err(io_error)?.len() != segment.bytes {
            return Err(corrupt("sealed WAL length mismatch"));
        }
        let reader = GovernedReader::new(file, governor.clone(), context);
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
    let mut current = files::open_regular(
        &files::segment_path(directory, manifest.current_segment_id),
        writable,
    )?;
    let observed_current_bytes = current.metadata().map_err(io_error)?.len();
    let (current_frames, valid_current_bytes) = {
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
        },
        current,
        manifest_file,
    })
}

pub(crate) fn open(
    database_dir: &Path,
    config: &WalConfig,
    mode: OpenMode,
    hooks: &Hooks,
    health: &WalHealth,
    governor: &DeviceIoGovernor,
    visitor: &mut impl FnMut(crate::RecoveredFrame) -> Result<()>,
) -> Result<Scanned> {
    config.validate()?;
    if mode != OpenMode::Existing {
        fs::create_dir_all(database_dir).map_err(io_error)?;
    }
    files::ensure_directory(database_dir)?;
    let directory = database_dir.join("wal");
    if mode != OpenMode::Existing && !directory.try_exists().map_err(io_error)? {
        fs::create_dir(&directory).map_err(io_error)?;
    }
    let inventory = files::Inventory::read(&directory, config)?;
    let has_manifest = directory
        .join(files::MANIFEST_NAME)
        .try_exists()
        .map_err(io_error)?;
    if !has_manifest {
        if mode == OpenMode::Existing {
            return Err(corrupt("active WAL Manifest is missing"));
        }
        if !inventory.initialization_only {
            return Err(corrupt(
                "missing WAL Manifest with nonempty or unrecognized files",
            ));
        }
        inventory.admit_outputs(if inventory.segments.is_empty() { 2 } else { 1 }, config)?;
        initialize(database_dir, config, hooks, health, governor)?;
    }
    let mut scanned = scan_with(
        &directory,
        config,
        true,
        governor,
        IoContext::commit_recovery(),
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
        files::sync_directory(&directory, governor, IoContext::commit_recovery())?;
        hooks.hit(FaultPoint::OpenParentSync)?;
        files::sync_directory(database_dir, governor, IoContext::commit_recovery())?;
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
) -> Result<()> {
    let directory = database_dir.join("wal");
    let bytes = manifest::encode(&WalManifest::empty(), config)?;
    let result = (|| {
        let mut attempt = health.fence.begin_io(PublicationPhase::FileCreate)?;
        let path = files::segment_path(&directory, 1);
        let current = if path.try_exists().map_err(io_error)? {
            let file = files::open_regular(&path, true)?;
            if file.metadata().map_err(io_error)?.len() != 0 {
                return Err(corrupt("nonempty initial WAL cannot be reused"));
            }
            file
        } else {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(path)
                .map_err(io_error)?
        };
        hooks.hit(FaultPoint::InitialFileCreated)?;
        attempt.at(PublicationPhase::FileSync);
        metadata_operation(governor, IoContext::commit_recovery(), || {
            current.sync_all()
        })?;
        hooks.hit(FaultPoint::InitialFileSynced)?;
        files::sync_directory(&directory, governor, IoContext::commit_recovery())?;
        files::sync_directory(database_dir, governor, IoContext::commit_recovery())?;
        hooks.hit(FaultPoint::InitialDirectorySynced)?;
        manifest::publish(
            &directory,
            &bytes,
            &mut attempt,
            hooks,
            governor,
            IoContext::commit_recovery(),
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
