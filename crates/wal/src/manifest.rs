use crate::{
    WalConfig, WalManifest,
    faults::{FaultPoint, Hooks},
    files,
    frame::FrameVersion,
    model::{corrupt, io_error, limit},
};
use cognivium_common::{
    Result, StableError,
    publication::{IoAttempt, PublicationPhase},
};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::Path,
};

pub(crate) fn validate(manifest: &WalManifest, config: &WalConfig) -> Result<()> {
    if !matches!(manifest.format_version, 1 | 2) {
        return Err(StableError::new(
            "INCOMPATIBLE_FORMAT",
            "unsupported WAL Manifest version",
        ));
    }
    if manifest.current_frame_version != manifest.format_version {
        return Err(corrupt("WAL Manifest/current frame version mismatch"));
    }
    if manifest.generation == 0 {
        return Err(corrupt("zero WAL generation"));
    }
    if manifest.sealed.len() > config.max_sealed_segments {
        return Err(limit("sealed WAL count exceeds capacity"));
    }
    let mut previous_id = 0;
    let mut next_seq = 1;
    let mut previous_digest = None;
    let mut durable_head = 0;
    for segment in &manifest.sealed {
        let version = FrameVersion::from_number(segment.frame_version)?;
        if manifest.format_version == 1 && version != FrameVersion::Legacy {
            return Err(corrupt("legacy WAL Manifest cannot contain v2 frames"));
        }
        if segment.id <= previous_id
            || segment.first_commit_seq != next_seq
            || segment.last_commit_seq < next_seq
            || segment.bytes < (version.header_len() + crate::frame::MARKER.len()) as u64
            || segment.previous_digest.as_ref() != previous_digest
            || segment.digest.algorithm != "blake3"
            || segment.digest.value.len() != 64
            || !segment
                .digest
                .value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(corrupt(
                "invalid WAL segment identity, coverage or digest chain",
            ));
        }
        next_seq = segment
            .last_commit_seq
            .checked_add(1)
            .ok_or_else(|| corrupt("WAL coverage overflow"))?;
        durable_head = segment.last_commit_seq;
        previous_id = segment.id;
        previous_digest = Some(&segment.digest);
    }
    if manifest.current_segment_id <= previous_id
        || manifest.current_first_commit_seq != next_seq
        || manifest.durable_head != durable_head
    {
        return Err(corrupt("WAL active segment or durable coverage mismatch"));
    }
    Ok(())
}

pub(crate) fn encode(manifest: &WalManifest, config: &WalConfig) -> Result<Vec<u8>> {
    validate(manifest, config)?;
    let bytes = serde_json::to_vec_pretty(manifest)
        .map_err(|error| StableError::new("MANIFEST_INVALID", error.to_string()))?;
    if bytes.len() > config.max_manifest_bytes {
        return Err(limit("encoded WAL Manifest exceeds capacity"));
    }
    Ok(bytes)
}

pub(crate) fn read(directory: &Path, config: &WalConfig) -> Result<(WalManifest, File)> {
    let mut file = files::open_regular(&directory.join(files::MANIFEST_NAME), false)?;
    let bytes = files::read_bounded(&mut file, config.max_manifest_bytes)?;
    let manifest: WalManifest = serde_json::from_slice(&bytes)
        .map_err(|error| StableError::new("MANIFEST_INVALID", error.to_string()))?;
    validate(&manifest, config)?;
    Ok((manifest, file))
}

pub(crate) fn publish(
    directory: &Path,
    bytes: &[u8],
    attempt: &mut IoAttempt<'_>,
    hooks: &Hooks,
) -> Result<()> {
    attempt.at(PublicationPhase::FileCreate);
    let temporary = files::temporary_path(directory);
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)
        .map_err(io_error)?;
    hooks.hit(FaultPoint::ManifestCreated)?;
    file.write_all(bytes).map_err(io_error)?;
    hooks.hit(FaultPoint::ManifestWritten)?;
    attempt.at(PublicationPhase::FileSync);
    file.sync_all().map_err(io_error)?;
    hooks.hit(FaultPoint::ManifestFileSynced)?;
    attempt.at(PublicationPhase::PointerReplace);
    hooks.hit(FaultPoint::BeforeReplace)?;
    fs::rename(temporary, directory.join(files::MANIFEST_NAME)).map_err(io_error)?;
    attempt.at(PublicationPhase::DirectorySync);
    hooks.hit(FaultPoint::ManifestReplaced)?;
    files::sync_directory(directory)?;
    attempt.at(PublicationPhase::MemoryInstall);
    hooks.hit(FaultPoint::ManifestDirectorySynced)?;
    Ok(())
}
